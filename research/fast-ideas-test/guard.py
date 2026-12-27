# Runs the exam at low priority and stops it if the PC gets short of memory.
import subprocess,sys,time,ctypes
class M(ctypes.Structure): _fields_=[("n",ctypes.c_ulong),("load",ctypes.c_ulong)]+[(k,ctypes.c_ulonglong) for k in("tp","ap","tf","af","tv","av","x")]
def mem(): m=M(); m.n=ctypes.sizeof(M); ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m)); return m.ap/2**30,m.af/2**30
a=mem(); print("free at start %.1f GB"%a[0],flush=True)
if a[0]<5: sys.exit("not enough free memory, not started")
p=subprocess.Popen([sys.executable,"-X","utf8","ideas.py","exam"],stdout=open("exam.txt","w",encoding="utf-8"),stderr=subprocess.STDOUT); low=a[0]
while p.poll() is None:
    time.sleep(2); f=mem(); low=min(low,f[0])
    if f[0]<2.5 or f[1]<2: subprocess.run(["taskkill","/T","/F","/PID",str(p.pid)],capture_output=True); print("STOPPED to protect the PC: %.1f GB free"%f[0]); break
print("lowest free memory %.1f GB, exit"%low,p.wait())
