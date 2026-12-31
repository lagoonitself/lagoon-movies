package com.freedooom.tv;
import com.sun.net.httpserver.HttpServer; import java.net.*; import java.util.*; import java.io.*;
/** Runs only the streaming proxy. stdin: "hint SEC", "prepare SEC", "stats", "quit". */
class Host {
  public static void main(String[] a) throws Exception {
    System.setProperty("http.maxConnections", a[2].equals("new")?"16":"5");
    var proxy=new StreamProxy(); boolean hls=a[1].equals("hls");
    var dir=new File(a[3]); 
    if(a[2].equals("new")) { proxy.getClass().getDeclaredMethod("useDisk",File.class).invoke(proxy,dir); }
    var srv=HttpServer.create(new InetSocketAddress("127.0.0.1",0),64); srv.setExecutor(java.util.concurrent.Executors.newCachedThreadPool(r->{var t=new Thread(r);t.setDaemon(true);return t;}));
    srv.createContext("/p/",proxy::handleProgressive); srv.createContext("/h/",proxy::handleHls); srv.start(); DesktopMain.port=srv.getAddress().getPort();
    
    String u=proxy.register(a[0],Map.of(),hls,false); String sid=StreamProxy.sidOf(u); if(a[2].equals("new")) { Class.forName("com.freedooom.tv.HostLog").getDeclaredMethod("on").invoke(null);} System.out.println(u); System.out.flush();
    var in=new BufferedReader(new InputStreamReader(System.in)); String l; System.setProperty("http.KeepAlive.remainingData","0");
    while((l=in.readLine())!=null){ String[] p=l.split(" "); try{ switch(p[0]){
      case "hint": proxy.getClass().getDeclaredMethod("hint",String.class,double.class).invoke(proxy,sid,Double.parseDouble(p[1])); break;
      case "jump": proxy.getClass().getDeclaredMethod("jump",String.class,double.class).invoke(proxy,sid,Double.parseDouble(p[1])); break;
      case "ready": System.out.println("ready "+proxy.getClass().getDeclaredMethod("ready",String.class,double.class).invoke(proxy,sid,Double.parseDouble(p[1]))); System.out.flush(); break;
      case "duration": proxy.getClass().getDeclaredMethod("setDuration",String.class,double.class).invoke(proxy,sid,Double.parseDouble(p[1])); break;
      case "prepare": proxy.getClass().getDeclaredMethod("prepare",String.class,Map.class,double.class).invoke(proxy,a[0],Map.of(),Double.parseDouble(p[1])); break;
      case "opened": proxy.getClass().getDeclaredMethod("opened",String.class).invoke(proxy,sid); break;
      case "stats": var s=proxy.session(sid); String x="mbps "+Math.round(s.lastMbps)+" conns "+s.lastWorkers; try{ var f=s.getClass().getDeclaredField("film").get(s); if(f!=null){ x+=" ahead "+Math.round((double)f.getClass().getDeclaredMethod("aheadSeconds").invoke(f))+"s now "+Math.round((double)f.getClass().getDeclaredMethod("throughputMbps").invoke(f))+" Mbps got "+((long)f.getClass().getDeclaredMethod("downloadedBytes").invoke(f)>>20)+"MB"; } }catch(NoSuchFieldException e){} System.out.println(x); System.out.flush(); break;
      case "quit": try{proxy.getClass().getDeclaredMethod("close").invoke(proxy);}catch(NoSuchMethodException e){} System.exit(0);
    } }catch(Exception e){System.out.println("err "+e);} }
    System.exit(0);
  }
}
