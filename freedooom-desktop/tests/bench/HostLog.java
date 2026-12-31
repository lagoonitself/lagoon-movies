package com.freedooom.tv; class HostLog { static void on(){ TurboCache.setLogger(x->System.err.println("LOG "+x)); } }
