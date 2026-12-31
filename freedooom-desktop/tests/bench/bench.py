#!/usr/bin/env python3
"""Old against new, with a real mpv, on a simulated internet. Needs Linux, tc, mpv and java; no admin rights.
usage: bench.py WORK_DIR [conditions|all] [runs]     WORK_DIR holds films/, old/ and new/ (compiled engine + Host classes)
The score is seconds of film lost: the wait of a skip and every pause in the six seconds after it, together."""
import subprocess,sys,json,socket,time,os,threading,queue,shutil,statistics as st
TMP=os.environ.get('TMPD') or os.path.join(os.path.abspath(sys.argv[2 if sys.argv[1:2]==['--inside'] else 1]),'tmp')
HERE=os.path.dirname(os.path.abspath(__file__))
#  name        Mbps  round trip ms  loss%  Mbps/conn  max conns  freeze every  file
COND={
 "slow5":    (6,   80,  0,   0, 0, 0,  "low.mkv"),
 "home20":   (20,  60,  0,   0, 0, 0,  "film.mkv"),
 "fast100":  (100, 40,  0,   0, 0, 0,  "film.mkv"),
 "far":      (190, 270, 0,   8, 0, 0,  "film.mkv"),
 "lossy":    (100, 120, 0.5, 0, 0, 0,  "film.mkv"),
 "freezing": (100, 120, 0,  10, 0, 15, "film.mkv"),
 "limit4":   (100, 80,  0,  12, 4, 0,  "film.mkv"),
 "mp4":      (100, 150, 0,  10, 0, 0,  "film.mp4"),
 "slowhls":  (6,   80,  0,   0, 0, 0,  "lowhls/index.m3u8"),
 "hls":      (100, 150, 0,  10, 0, 0,  "hls/index.m3u8"),
}
SKIPS=[300,10,10,480,-10,200]
def inside(work,which,name,hover):
    mbps,rtt,loss,per,most,freeze,film=COND[name]; sh=lambda c:subprocess.run(c,shell=True,check=True,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    sh("ip link set lo up; ip link set lo mtu 1500; ip link set lo gso_max_size 1500 gso_max_segs 1")
    sh("tc qdisc add dev lo root handle 1: prio bands 3 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0")
    queue_=max(200,int(mbps*1e6/8*max(rtt,100)/1000/1500))
    sh(f"tc qdisc add dev lo parent 1:2 handle 20: netem delay {rtt/2}ms limit 5000; tc qdisc add dev lo parent 1:3 handle 30: netem delay {rtt/2}ms {f'loss {loss}%' if loss else ''} rate {mbps}mbit limit {queue_+int(mbps*1e6/8*rtt/2000/1500)}")
    sh("tc filter add dev lo parent 1: protocol ip u32 match ip dport 9000 0xffff flowid 1:2; tc filter add dev lo parent 1: protocol ip u32 match ip sport 9000 0xffff flowid 1:3")
    tmp=f"{TMP}/{os.getpid()}-{which}-{name}"; os.makedirs(tmp); os.chdir(tmp); null=subprocess.DEVNULL
    srv=subprocess.Popen(["java","-cp",work+"/server","RangeServer",work+"/films","9000",str(per),str(most),str(freeze)],stderr=null); time.sleep(.7)
    kind="hls" if film.endswith("m3u8") else "file"
    host=subprocess.Popen(["java","-Xmx384m","-cp",f"{work}/{which}","com.freedooom.tv.Host","http://127.0.0.1:9000/"+film,kind,which,tmp],stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=open("host.err","w"),text=True)
    url=host.stdout.readline().strip()
    def say(m): host.stdin.write(m+"\n"); host.stdin.flush()
    new=which=="new"
    opts=["--demuxer-max-bytes=160MiB","--demuxer-readahead-secs=20","--hr-seek=no","--demuxer-mkv-subtitle-preroll=no","--cache-secs=10","--cache-pause-wait=0.5"]+os.environ.get("NEWOPTS","").split() if new else ["--demuxer-max-bytes=400MiB","--demuxer-readahead-secs=60","--hr-seek=yes","--cache-pause-wait=1.2"]
    mpv=subprocess.Popen(["mpv","--no-config","--idle=yes","--vo=null","--ao=null","--profile=fast","--keep-open=yes","--cache=yes","--demuxer-max-back-bytes=96MiB","--network-timeout=12","--demuxer-lavf-o-add=extension_picky=0","--demuxer-lavf-o-add=allowed_segment_extensions=ALL","--hls-bitrate=max","--ytdl=no","--input-ipc-server=m.sock","--msg-level=all=v","--log-file=mpv.log"]+opts,stdout=null,stderr=null)
    s=socket.socket(socket.AF_UNIX)
    for _ in range(100):
        try: s.connect("m.sock"); break
        except OSError: time.sleep(.05)
    q=queue.Queue(); v={"pos":0.0,"stall":0}
    def rd():
        b=b""
        while True:
            try: x=s.recv(65536)
            except OSError: return
            if not x: return
            b+=x
            while b"\n" in b:
                l,b=b.split(b"\n",1); m=json.loads(l)
                if m.get("name")=="time-pos" and m.get("data") is not None: v["pos"]=m["data"]
                if m.get("name")=="duration" and m.get("data") and new: say(f"duration {m['data']}"); say("opened")
                if m.get("event")=="playback-restart": q.put(time.time())
    cmd=lambda *a:s.sendall(json.dumps({"command":list(a)}).encode()+b"\n")
    threading.Thread(target=rd,daemon=True).start(); cmd("observe_property",2,"time-pos"); cmd("observe_property",3,"duration")
    def measure(window,*c):
        while not q.empty(): q.get()
        t=time.time(); cmd(*c)
        try: first=q.get(timeout=window)-t
        except queue.Empty: return window,window
        time.sleep(.02); at=v["pos"]; time.sleep(max(0,t+window-time.time())); return first,max(0.0,window-(v["pos"]-at))
    if new and kind=="file": say("prepare 120")
    first,lost=measure(12,"loadfile",url,"replace",-1,{"start":"120"}); out=[lost]; firsts=[first]
    for x in SKIPS:
        rel=x in(10,-10); target=v["pos"]+x if rel else x; mode=("relative" if rel else "absolute")
        if new:
            if hover and not rel: say(f"hint {target}"); time.sleep(.7)
            if rel:
                exact=True
                if kind=="file": say(f"ready {target}"); exact=host.stdout.readline().strip()=="ready true"
                mode+="+exact" if exact else "+keyframes"
            else: mode+="+keyframes"
            say(f"jump {target}")
        f,l=measure(6,"seek",x,mode); firsts.append(f); out.append(l)
    json.dump({"lost":out,"first":firsts,"pauses":open("mpv.log",errors="replace").read().count("Enter buffering")},open("result.json","w"))
    s.close(); mpv.kill(); host.kill(); srv.kill()
def main():
    work=os.path.abspath(sys.argv[1]); names=list(COND) if len(sys.argv)<3 or sys.argv[2]=="all" else sys.argv[2].split(","); runs=int(sys.argv[3]) if len(sys.argv)>3 else 1
    which=os.environ.get("ONLY","old,new,hover").split(","); shutil.rmtree(TMP,ignore_errors=True); os.makedirs(TMP); res={}
    jobs=[(n,w) for _ in range(runs) for n in names for w in which]
    gate=threading.Semaphore(int(os.environ.get("JOBS","9")))
    def go(n,w):
        with gate:
            p=subprocess.Popen(["unshare","-Urn",sys.executable,os.path.abspath(__file__),"--inside",work,"new" if w=="hover" else w,n,"1" if w=="hover" else "0"],stderr=subprocess.PIPE,text=True)
            try: _,e=p.communicate(timeout=90)
            except subprocess.TimeoutExpired: p.kill(); e="timeout"
            f=f"{TMP}/{p.pid}-{'new' if w=='hover' else w}-{n}/result.json"
            if os.path.exists(f): res.setdefault((n,w),[]).append(json.load(open(f)))
            else: print("no result",n,w,(e or "")[-300:])
    th=[threading.Thread(target=go,args=j) for j in jobs]; [t.start() or time.sleep(.15) for t in th]; [t.join() for t in th]
    print(f"{'condition':9s} {'version':6s} {'start lost':>10s} {'skip lost avg':>13s} {'worst':>6s} {'first picture':>13s} {'pauses':>7s}   each skip")
    for n in names:
        for w in which:
            r=res.get((n,w)); 
            if not r: continue
            sk=[x for y in r for x in y["lost"][1:]]; fp=[x for y in r for x in y["first"][1:]]
            print(f"{n:9s} {w:6s} {st.mean(y['lost'][0] for y in r):9.1f}s {st.mean(sk):12.2f}s {max(sk):5.1f}s {st.mean(fp):12.2f}s {st.mean(y.get('pauses',0) for y in r):7.1f}   "+" ".join(f"{st.mean(y['lost'][i] for y in r):.1f}" for i in range(1,len(SKIPS)+1)))
if __name__=="__main__":
    if sys.argv[1]=="--inside": inside(sys.argv[2],sys.argv[3],sys.argv[4],sys.argv[5]=="1")
    else: main()
