import test from 'node:test'
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import {runInNewContext} from 'node:vm'

const source = readFileSync(new URL('../components/gateway/gateway-page.tsx', import.meta.url), 'utf8')
const end = source.indexOf('}, [selectedGroupID, groupOverviewNonce])')
const start = source.lastIndexOf('useEffect(() => {', end)
assert.ok(start >= 0 && end > start)
const effectSource = source.slice(start, end)
  .replace('apiFetch<GatewayGroupUsageOverview>', 'apiFetch')
  .replace(/: AbortController \| null/g, '')
  .replace(/: number \| undefined/g, '') + '})'
const tick = () => new Promise(resolve => setImmediate(resolve))

function mount(groupID = 1) {
  const state = { requests: [], group: null, stale: false, refreshTime: '', timers: [], interval: null, abortReject: true }
  class FakeAbortController {
    constructor() {
      const listeners = []
      this.signal = { aborted: false, addEventListener: (_name, callback) => listeners.push(callback) }
      this.abort = () => {
        if (this.signal.aborted) return
        this.signal.aborted = true
        for (const listener of listeners) listener()
      }
    }
  }
  const env = {
    selectedGroupID: groupID,
    overviewGroupRef: {current: null},
    useEffect: callback => { state.dispose = callback() },
    setOverviewTime: value => { state.refreshTime = value },
    setOverviewStale: value => { state.stale = value },
    setGroupOverview: value => { state.group = value },
    AbortController: FakeAbortController,
    apiFetch: (url, options) => new Promise((resolve, reject) => {
      state.requests.push({ url, options, resolve, reject })
      options.signal.addEventListener('abort', () => { if (state.abortReject) reject(new Error('AbortError')) })
    }),
    window: {
      setTimeout(callback, ms) { assert.equal(ms, 8000); const timer = { callback, cleared: false }; state.timers.push(timer); return timer },
      clearTimeout(timer) { if (timer) timer.cleared = true },
      setInterval(callback, ms) { assert.equal(ms, 10000); state.interval = { callback, cleared: false }; return state.interval },
      clearInterval(timer) { if (timer) timer.cleared = true },
    },
    document: {
      hidden: false,
      addEventListener(name, callback) { assert.equal(name, 'visibilitychange'); state.focus = callback },
      removeEventListener(name, callback) { assert.equal(name, 'visibilitychange'); assert.equal(callback, state.focus); state.focus = null },
    },
  }
  state.setHidden = value => { env.document.hidden = value }
  const run = () => runInNewContext(effectSource, env)
  state.remount = id => { state.dispose(); env.selectedGroupID = id; run() }
  run()
  return state
}

test('times out a stuck overview request and the next poll recovers', async () => {
  const s = mount()
  await tick()
  assert.equal(s.requests.length, 1)
  for (let i = 0; i < 6; i++) s.interval.callback()
  assert.equal(s.requests.length, 1, 'single-flight prevents overlapping fetches')
  s.timers[0].callback()
  await tick()
  assert.equal(s.requests[0].options.signal.aborted, true)
  assert.equal(s.stale, true)
  s.interval.callback()
  await tick()
  assert.equal(s.requests.length, 2, 'next poll starts after timed-out request settles')
  s.requests[1].resolve({ total_requests: 7 })
  await tick()
  assert.equal(s.group.total_requests, 7)
  assert.equal(s.stale, false)
  s.dispose()
  assert.equal(s.interval.cleared, true)
})

test('hidden page cancels request and visible page immediately refreshes', async () => {
  const s = mount()
  await tick()
  s.setHidden(true)
  s.focus()
  assert.equal(s.requests[0].options.signal.aborted, true)
  await tick()
  assert.equal(s.stale, false, 'background abort is not shown as an API error')
  s.setHidden(false)
  s.focus()
  await tick()
  assert.equal(s.requests.length, 2)
  s.requests[1].resolve({ total_requests: 8 })
  await tick()
  assert.equal(s.group.total_requests, 8)
  s.dispose()
})

test('late result from previous group cannot overwrite the selected group', async () => {
  const s = mount()
  await tick()
  s.abortReject = false
  const oldRequest = s.requests[0]
  s.remount(2)
  await tick()
  const newRequest = s.requests[1]
  assert.match(newRequest.url, /\/groups\/2\/overview$/)
  newRequest.resolve({ total_requests: 2 })
  await tick()
  oldRequest.resolve({ total_requests: 1 })
  await tick()
  assert.equal(s.group.total_requests, 2)
  s.dispose()
})

test('first-load failure and stale refresh state have visible UI', () => {
  assert.match(source, /overviewStale && !groupOverview/)
  assert.match(source, /近 1 小时统计暂时加载失败/)
  assert.match(source, /刷新失败，显示上次结果/)
})
test('same-group refresh failure preserves the previous successful overview', async () => {
 const s=mount()
 await tick()
 s.requests[0].resolve({ total_requests: 12 })
 await tick()
 assert.equal(s.group.total_requests,12)
 s.remount(1)
 await tick()
 s.requests[1].reject(new Error('offline'))
 await tick()
 assert.equal(s.stale,true)
 assert.equal(s.group.total_requests,12)
 s.dispose()
})
