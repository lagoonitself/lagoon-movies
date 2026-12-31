'use strict'
// How long from pressing Play until the film runs. Real engine, mpv and film servers, on an invisible screen (needs sway).
// usage: node start.cjs APP_DIR[,APP_DIR2...] FILMS.json [look seconds]   Several versions take turns on each film.
// FILMS.json: [{"id":"tmdb","imdb":"tt..","title":"..","year":"..","runtime":"120","lang":"Original","origLang":"Telugu"}, ...]
const { spawn } = require('child_process')
const fs = require('fs'), net = require('net'), os = require('os'), path = require('path')
const [apps, list, look = '1.5'] = process.argv.slice(2)
const films = JSON.parse(fs.readFileSync(list, 'utf8'))
const sleep = ms => new Promise(r => setTimeout(r, ms))
const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'lgst-'))
const now = () => performance.now()

async function screen() {
  const dir = process.env.XDG_RUNTIME_DIR, before = new Set(fs.readdirSync(dir))
  fs.writeFileSync(path.join(tmp, 'sway'), 'output HEADLESS-1 resolution 1920x1080@60Hz\ndefault_border none\n')
  const env = { ...process.env, WLR_BACKENDS: 'headless', WLR_LIBINPUT_NO_DEVICES: '1' }
  for (const k of ['DISPLAY', 'WAYLAND_DISPLAY', 'SWAYSOCK', 'HYPRLAND_INSTANCE_SIGNATURE']) delete env[k]
  const sway = spawn('sway', ['-c', path.join(tmp, 'sway')], { env, stdio: 'ignore' })
  for (let i = 0; i < 50; i++) {
    await sleep(100)
    const made = fs.readdirSync(dir).find(f => /^wayland-\d+$/.test(f) && !before.has(f))
    if (made) { process.env.WAYLAND_DISPLAY = made; delete process.env.DISPLAY; await sleep(300); return sway }
  }
  throw new Error('no screen')
}

class App {
  constructor(root, n) {
    this.root = path.resolve(root); this.name = path.basename(this.root) + n; this.dir = path.join(tmp, this.name)
    fs.mkdirSync(path.join(this.dir, 'data'), { recursive: true })
    this.logs = fs.createWriteStream(path.join(this.dir, 'app.log'))
  }
  async start() {
    const { Engine } = require(path.join(this.root, 'electron/engine.js')), { Player } = require(path.join(this.root, 'electron/player.js'))
    const mpv = path.join(this.dir, 'mpv')
    fs.writeFileSync(mpv, `#!/bin/sh\nexec mpv "$@" --ao=null --log-file=${this.dir}/mpv.log --msg-level=all=v\n`, { mode: 0o755 })
    const log = m => this.logs.write(new Date().toISOString().slice(11) + ' ' + m + '\n')
    this.engine = new Engine({ resources: null, devRoot: this.root, dataDir: path.join(this.dir, 'data'), uiDir: path.join(this.root, 'ui'), log })
    this.player = new Player({ mpvPath: mpv, scriptPath: path.join(this.root, 'mpv/freedooom.lua'), fontsDir: path.join(this.root, 'ui/fonts'),
      prefs: { get: (k, d) => d, set() {} }, log })
    this.player.ipcPath = path.join(this.dir, 's')
    const { engine, player } = this
    engine.on('event', ev => {
      if (ev.event === 'play') { this.mark('play'); this.host = ev.hls ? 'hls' : 'file'; player.play(ev, null) }
      else if (ev.event === 'mpv') { if (player.session === ev.session) player.command(ev.args) }
      else if (ev.event === 'osc') player.osc(ev.session, ev.state)
      else if (ev.event === 'notice') player.notice(ev.session, ev.text, ev.ms)
      else if (ev.event === 'stop') player.stopSession(ev.session)
      else if (ev.event === 'activity' && process.env.SERVERS && ev.kind === 'provider') console.log('   ', ev.data.ms + ' ms', ev.data.provider, ev.data.result, ev.data.streams, ev.data.reason || '')
      else if (ev.event === 'dialog') this.dialog = ev.title || this.dialog
    })
    // The spinner is gone when mpv has really handled the message that says so.
    const send = player._send.bind(player)
    player._send = (c, ...more) => {
      const reply = send(c, ...more)
      if (c[2] === 'fd-state' && c[3].includes('"buffering":false')) reply.then(r => { if (r.error === 'success' && this.t && this.t.play) this.mark('spinner') })
      return reply
    }
    player.on('tick', t => engine.cmd(t))
    player.on('error', (session, reason) => engine.cmd({ cmd: 'player.error', session, reason: String(reason) }))
    engine.start(); await engine.ready; await player.ensure(null); await this.watch(); await sleep(1500)
  }
  mark(k) { if (this.t && this.t[k] === undefined) this.t[k] = now() }
  /** A second connection to mpv: what it says does not wait for the app's own commands. */
  watch() {
    return new Promise(ok => {
      const s = net.connect(this.player.ipcPath, ok); let buf = ''
      s.write('{"command":["observe_property",2,"paused-for-cache"]}\n{"command":["observe_property",3,"aid"]}\n')
      // The sound's clock: time-pos stands at 0 while a film whose time starts below zero already plays.
      setInterval(() => { if (this.t && this.t.picture) s.write('{"command":["get_property","audio-pts"],"request_id":7}\n') }, 50)
      s.on('error', () => {}).on('data', d => {
        buf += d
        for (let i; (i = buf.indexOf('\n')) >= 0; buf = buf.slice(i + 1)) {
          const m = JSON.parse(buf.slice(0, i))
          if (!this.t || !this.t.play) continue
          if (m.event === 'file-loaded') this.mark('loaded')
          if (m.event === 'playback-restart' && this.t.loaded) this.mark('picture')
          if (m.name === 'aid' && this.t.loaded) this.t.aid = now()
          if (m.request_id === 7 && this.t.picture && typeof m.data === 'number') {
            this.from ??= m.data
            if (process.env.TRACE) console.log(((now() - this.t.press) / 1000).toFixed(2), m.data)
            if (m.data - this.from >= 1) this.mark('runs')
            this.pos = m.data
          }
          if (m.name === 'paused-for-cache' && m.data && this.t.picture) this.pauses++
        }
      })
    })
  }
  async film(f) {
    this.t = {}; this.from = undefined; this.pos = 0; this.pauses = 0; this.dialog = ''; this.host = ''
    const q = new URLSearchParams({ type: 'movie', ...f, language: f.lang })
    await this.engine.lib('prefetch?' + q); await sleep(+look * 1000)
    this.t.press = now()
    this.engine.cmd({ cmd: 'nav', url: 'freedooom://watch?' + new URLSearchParams({ site: 'Auto', type: 'movie', seconds: '0', ...f }) })
    while (now() - this.t.press < 40000 && !this.t.runs && !this.dialog) await sleep(50)
    if (this.t.runs) await sleep(8000)
    const s = k => this.t[k] === undefined ? null : (this.t[k] - this.t.press) / 1000
    const lost = this.t.picture ? Math.max(0, (now() - this.t.picture) / 1000 - (this.pos - this.from)) : null
    const r = { film: f.title, app: this.name, kind: this.host, search: s('play'), loaded: s('loaded'), picture: s('picture'), audio: s('aid'),
      runs: s('runs'), spinner: s('spinner'), pauses: this.pauses, lost, dialog: this.dialog }
    this.t = {}
    this.engine.cmd({ cmd: 'back' }); await sleep(300); this.player.hide(); await sleep(500)
    return r
  }
}

async function main() {
  const sway = await screen(), all = [], versions = []
  for (const [i, a] of apps.split(',').entries()) { const v = new App(a, i); await v.start(); versions.push(v) }
  const f1 = v => v == null ? '   -' : v.toFixed(1).padStart(4)
  console.log('film                 version              kind search loaded picture audio  runs spinner pauses')
  for (const [i, f] of films.entries()) for (const v of i % 2 ? [...versions].reverse() : versions) {
    const r = await v.film(f); all.push(r)
    console.log(r.film.slice(0, 20).padEnd(20), r.app.slice(-20).padEnd(20), r.kind.padEnd(4), f1(r.search), '  ' + f1(r.loaded), '  ' + f1(r.picture),
      f1(r.audio), ' ' + f1(r.runs), ' ' + f1(r.spinner), '   ' + r.pauses, r.dialog)
  }
  for (const v of versions) {
    const rs = all.filter(r => r.app === v.name && r.runs), mid = k => { const x = rs.map(r => r[k]).filter(y => y != null).sort((a, b) => a - b); return x[x.length >> 1] }
    console.log(v.name, 'started', rs.length + '/' + films.length, ' middle values: search', f1(mid('search')), 'picture', f1(mid('picture')), 'runs', f1(mid('runs')), 'spinner', f1(mid('spinner')))
  }
  fs.writeFileSync(path.join(tmp, 'result.json'), JSON.stringify(all, null, 1)); console.log('logs:', tmp)
  versions.forEach(v => { v.engine.stop(); v.player.quit() }); await sleep(1800); sway.kill()
  versions.forEach(v => fs.rmSync(path.join(v.dir, 'data'), { recursive: true, force: true })) // gigabytes of film
  process.exit(0)
}
process.env.LAGOON_NO_ACTIVITY = '1'
main().catch(e => { console.error(e); process.exit(1) })
