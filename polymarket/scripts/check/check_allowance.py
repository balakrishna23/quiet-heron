import os, sys
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import BalanceAllowanceParams, AssetType

client = ClobClient(
    "https://clob.polymarket.com",
    key=os.environ["POLYMARKET_PRIVATE_KEY"],
    chain_id=137,
    signature_type=2,
    funder=os.environ["POLYMARKET_FUNDER"]
)
creds = client.create_or_derive_api_creds()
client.set_api_creds(creds)

result = client.get_balance_allowance(BalanceAllowanceParams(asset_type=AssetType.COLLATERAL, signature_type=2))
print("COLLATERAL balance/allowance:", result)
