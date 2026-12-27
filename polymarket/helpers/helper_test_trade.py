#!/usr/bin/env python3
"""2-Minute Test Trade — Jupiter DEX via Jito (wire-format signing, actual-balance sell)"""
import os, sys, json, time, base64, requests, base58, threading
from datetime import datetime
from solders.keypair import Keypair
from solders.pubkey import Pubkey as SoldersPubkey
from solders.signature import Signature as SoldersSignature
from solana.rpc.api import Client as SolanaClient
from solana.rpc.types import TokenAccountOpts

PRIVATE_KEY  = os.environ.get("SOLANA_PRIVATE_KEY","")
RPC_URL      = "https://api.mainnet-beta.solana.com"
JUPITER_QUOTE= "https://lite-api.jup.ag/swap/v1/quote"
JUPITER_SWAP = "https://lite-api.jup.ag/swap/v1/swap"
BINANCE_PRICE= "https://api.binance.com/api/v3/ticker/price"
BINANCE_KLINE= "https://api.binance.com/api/v3/klines"
USDC_MINT    = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
PRIORITY_FEE = 2_000_000
TRADE_USDC   = 5.0
HOLD_SECONDS = 120

JITO_ENDPOINTS = [
    "https://ny.mainnet.block-engine.jito.wtf/api/v1/transactions",
    "https://amsterdam.mainnet.block-engine.jito.wtf/api/v1/transactions",
    "https://tokyo.mainnet.block-engine.jito.wtf/api/v1/transactions",
]
TOKENS = {
    "BONK": ("BONKUSDT","DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263",5),
    "WIF":  ("WIFUSDT", "EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm",6),
    "JUP":  ("JUPUSDT", "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN", 6),
    "RAY":  ("RAYUSDT", "4k3Dyjzvzp8eMZWUXbBCjEvwSkkk59S5iCNLY3QrkX6R",6),
    "PYTH": ("PYTHUSDT","HZ1JovNiVvGrGNiiYvEozEVgZ58xaU3RKwX8eACQBCt3",6),
}

def log(m): print(f"[{datetime.now().strftime('%H:%M:%S')}]  {m}", flush=True)
def load_keypair(raw):
    raw=raw.strip()
    if raw.startswith("["): return Keypair.from_bytes(bytes(json.loads(raw)))
    return Keypair.from_bytes(base58.b58decode(raw))
def live_price(bs):
    return float(requests.get(BINANCE_PRICE,params={"symbol":bs},timeout=5).json()["price"])
def momentum_5m(bs):
    c=[float(x[4]) for x in requests.get(BINANCE_KLINE,params={"symbol":bs,"interval":"1m","limit":6},timeout=8).json()]
    return (c[-1]-c[0])/c[0]*100

def sign_raw_tx(kp, raw):
    """Sign wire-format Solana VersionedTransaction correctly."""
    n=raw[0]; ms=1+64*n; mb=raw[ms:]
    return bytes([n])+bytes(kp.sign_message(mb))+mb

def send_via_jito(signed):
    """Broadcast signed tx to all Jito endpoints in parallel."""
    b64=base64.b64encode(signed).decode()
    body={"jsonrpc":"2.0","id":1,"method":"sendTransaction",
          "params":[b64,{"encoding":"base64","skipPreflight":True}]}
    res=[None]; lock=threading.Lock()
    def _s(url):
        try:
            d=requests.post(url,json=body,timeout=10).json()
            if "result" in d:
                with lock:
                    if res[0] is None: res[0]=d["result"]
        except: pass
    ts=[threading.Thread(target=_s,args=(u,),daemon=True) for u in JITO_ENDPOINTS]
    for t in ts: t.start()
    for t in ts: t.join(timeout=12)
    return res[0]

def confirm(client, tx_sig, max_wait=60):
    sol_sig=SoldersSignature.from_string(tx_sig)
    for _ in range(max_wait//3):
        time.sleep(3)
        try:
            val=client.get_signature_statuses([sol_sig]).value[0]
            if val and val.err is None:
                cs=str(val.confirmation_status).lower()
                if "confirmed" in cs or "finalized" in cs: return True
            elif val and val.err:
                log(f"  ❌ on-chain error: {val.err}"); return False
        except: pass
    return False

def get_token_balance_raw(client, pubkey, mint):
    """Return exact raw token amount (integer lamports) for a given mint."""
    pk=SoldersPubkey.from_string(str(pubkey))
    opts=TokenAccountOpts(mint=SoldersPubkey.from_string(mint))
    for acct in (client.get_token_accounts_by_owner_json_parsed(pk,opts).value or []):
        try:
            parsed=acct.account.data.parsed
            info=parsed["info"] if isinstance(parsed,dict) else parsed.info
            raw=info["tokenAmount"]["amount"] if isinstance(info,dict) else info.token_amount.amount
            return int(raw)
        except: pass
    return 0

def do_swap(client, kp, input_mint, output_mint, amount_lam, label, retries=3):
    for attempt in range(1, retries+1):
        try:
            log(f"  [{label}] quote (attempt {attempt})...")
            q=requests.get(JUPITER_QUOTE,params={
                "inputMint":input_mint,"outputMint":output_mint,
                "amount":amount_lam,"slippageBps":500,
            },timeout=10); q.raise_for_status()
            sr=requests.post(JUPITER_SWAP,json={
                "quoteResponse":q.json(),"userPublicKey":str(kp.pubkey()),
                "wrapAndUnwrapSol":True,"dynamicComputeUnitLimit":True,
                "prioritizationFeeLamports":PRIORITY_FEE,
            },timeout=15); sr.raise_for_status()
            raw=base64.b64decode(sr.json()["swapTransaction"])
            signed=sign_raw_tx(kp,raw)
            tx_sig=send_via_jito(signed)
            if not tx_sig: log(f"  [{label}] Jito rejected"); continue
            log(f"  [{label}] ✈ → {tx_sig[:20]}...  confirming...")
            if confirm(client, tx_sig):
                log(f"  [{label}] ✅  https://solscan.io/tx/{tx_sig}")
                return tx_sig
            log(f"  [{label}] not confirmed — retrying...")
        except Exception as e: log(f"  [{label}] error: {e}"); time.sleep(1)
    return None

def main():
    if not PRIVATE_KEY: sys.exit("SOLANA_PRIVATE_KEY not set")
    kp=load_keypair(PRIVATE_KEY); client=SolanaClient(RPC_URL)
    log("="*60); log("  Jupiter 2-Min Test  (Jito + wire-format signing)")
    log(f"  Wallet: {kp.pubkey()}"); log("="*60)

    # 1 — pick token
    log("\n[1/4] 5-min momentum scan...")
    scores={}
    for sym,(bs,mint,dec) in TOKENS.items():
        try:
            mom=momentum_5m(bs); p=live_price(bs); scores[sym]=mom
            log(f"  {sym:6s}  ${p:.6f}  mom={mom:+.3f}%")
        except Exception as e: log(f"  {sym}: {e}")
    best=max(scores,key=scores.get); _,best_mint,best_dec=TOKENS[best]
    entry=live_price(TOKENS[best][0])
    log(f"\n  → {best} @ ${entry:.6f}  mom={scores[best]:+.3f}%")

    # 2 — buy
    usdc_before=get_token_balance_raw(client,kp.pubkey(),USDC_MINT)/1e6
    log(f"\n[2/4] USDC before: ${usdc_before:.4f}")
    sig_buy=do_swap(client,kp,USDC_MINT,best_mint,int(TRADE_USDC*1_000_000),"BUY")
    if not sig_buy: sys.exit("BUY failed")
    # Fetch ACTUAL received tokens — retry for RPC lag (up to 24s)
    actual_tok=0
    for _r in range(8):
        time.sleep(3)
        actual_tok=get_token_balance_raw(client,kp.pubkey(),best_mint)
        if actual_tok>0: break
        log(f"  waiting for balance to appear ({(_r+1)*3}s)...")
    log(f"  Actual on-chain: {actual_tok/(10**best_dec):.6f} {best}")
    if actual_tok==0: sys.exit("Balance never appeared — RPC issue")

    # 3 — hold
    log(f"\n[3/4] Holding {HOLD_SECONDS}s...")
    t0=time.time()
    while True:
        el=time.time()-t0
        if el>=HOLD_SECONDS: break
        cur=live_price(TOKENS[best][0])
        log(f"  t={el:5.0f}s  {best}=${cur:.6f}  P&L={(cur-entry)/entry*100:+.3f}%")
        time.sleep(min(15,HOLD_SECONDS-el))

    # 4 — sell exact on-chain balance
    exit_p=live_price(TOKENS[best][0]); pnl=(exit_p-entry)/entry*100
    log(f"\n[4/4] Selling {actual_tok/(10**best_dec):.6f} {best} → USDC  P&L={pnl:+.3f}%")
    sig_sell=do_swap(client,kp,best_mint,USDC_MINT,actual_tok,"SELL")
    if not sig_sell: log("  ❌ SELL failed — position open!")

    time.sleep(5)
    usdc_after=get_token_balance_raw(client,kp.pubkey(),USDC_MINT)/1e6
    net=usdc_after-usdc_before
    log(f"\n{'='*60}")
    log(f"  COMPLETE — {best}  entry ${entry:.6f} → exit ${exit_p:.6f}  P&L={pnl:+.3f}%")
    log(f"  USDC: ${usdc_before:.4f} → ${usdc_after:.4f}  net=${net:+.4f}")
    log(f"  Buy:  https://solscan.io/tx/{sig_buy}")
    if sig_sell: log(f"  Sell: https://solscan.io/tx/{sig_sell}")
    log(f"{'='*60}")

if __name__=="__main__": main()
