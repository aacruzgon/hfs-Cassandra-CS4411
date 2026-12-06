// One benchmark operation against one HFS instance, driven by bench.py.
//
// Open loop (MODE=open): k6's constant-arrival-rate executor starts RATE
// iterations per second whether or not earlier ones have answered, on at most
// VUS virtual users. A saturated system therefore shows as latency and as
// dropped_iterations, not as a lower offered rate.
//
// Closed loop (MODE=closed): VUS virtual users, each sending its next request
// when the last one has answered. Used only to measure capacity for the
// calibration, and for the long saturating runs behind the LWT steady-state
// bins.
//
// Every number comes from k6's CSV output, which bench.py reduces to one row
// per request. Nothing in this script aggregates or classifies.
//
// The named cases of roadmap row 8.4 (README "Named cases") add these operations:
// - hotkey-marker: rounds of PUTs racing onto a fresh delete marker. Its measured run reads
//   its markers from MARKERS_FILE, made by bench.py before the window; only the warm-up makes
//   its own in setup(), and the warm-up is not analysed.
// - has: a broad _has search.
// - massupdate: every Observation PUT once (shared-iterations).

import http from 'k6/http';
import exec from 'k6/execution';
import { sleep } from 'k6';
import { SharedArray } from 'k6/data';
import { Counter, Trend } from 'k6/metrics';

const OP = __ENV.OP;
const BASE = __ENV.BASE_URL;
const VUS = Number(__ENV.VUS);
// maxVUs on an open-loop run: the concurrency unless bench.py's --max-vus-factor
// raises it. All of them are allocated before the run, so none is created mid-window.
const MAX_VUS = Number(__ENV.MAX_VUS || VUS);
const DURATION = __ENV.DURATION;
const MODE = __ENV.MODE || 'open';
const RATE = Number(__ENV.RATE || 0);
const SEARCH_OPS = ['token', 'date', 'uri'];
// The named cases' search: its queries come from bench.py's named-search.json.
const NAMED_SEARCH_OPS = ['has'];
// hotkey-marker: one round every ROUND_MS; each round's VUs PUT onto one fresh delete marker.
const ROUND_MS = Number(__ENV.ROUND_MS || 250);

// A request in flight when the window closes may finish for this long; its
// row is kept. Longer would stretch the run past its window.
const GRACEFUL_STOP = '10s';

const scenario =
  OP === 'massupdate'
    ? {
        // Every Observation exactly once, on VUS virtual users, as fast as they answer.
        executor: 'shared-iterations',
        vus: VUS,
        iterations: Number(__ENV.ITERATIONS),
        maxDuration: DURATION,
        gracefulStop: GRACEFUL_STOP,
      }
    : MODE === 'open'
    ? {
        executor: 'constant-arrival-rate',
        rate: RATE,
        timeUnit: '1s',
        duration: DURATION,
        preAllocatedVUs: MAX_VUS,
        maxVUs: MAX_VUS,
        gracefulStop: GRACEFUL_STOP,
      }
    : { executor: 'constant-vus', vus: VUS, duration: DURATION, gracefulStop: GRACEFUL_STOP };

export const options = {
  discardResponseBodies: true,
  scenarios: { load: scenario },
};
if (OP === 'hotkey-marker') {
  // setup() makes one marker per round, two requests each.
  options.setupTimeout = '900s';
}

const HEADERS = {
  'Content-Type': 'application/fhir+json',
  Accept: 'application/fhir+json',
};

// Each array is built once and shared, read-only, by every virtual user.
const LINES = (name, path) =>
  new SharedArray(name, () => open(path).split('\n').filter((line) => line.length > 0));

const ids = OP === 'read' ? LINES('ids', __ENV.IDS_FILE) : null;
const bodies = OP === 'create' || OP === 'update' ? LINES('bodies', __ENV.BODIES_FILE) : null;
const queries = SEARCH_OPS.includes(OP)
  ? new SharedArray('queries', () => JSON.parse(open(__ENV.SEARCH_FILE))[OP])
  : NAMED_SEARCH_OPS.includes(OP)
    ? new SharedArray('queries', () => JSON.parse(open(__ENV.NAMED_SEARCH_FILE))[OP])
    : null;
// hotkey-marker: whether the clients stayed in step. Each PUT's lag behind its round's scheduled
// start, and how many started more than ROUND_MS late (bench.py reads both from k6's summary).
// Created for hotkey-marker only, so no other operation's summary changes.
const roundLag = OP === 'hotkey-marker' ? new Trend('round_start_lag_ms') : null;
const latePuts = OP === 'hotkey-marker' ? new Counter('late_puts') : null;
// hotkey-marker: the measured run's markers, made by bench.py (open() works only here, in init).
const presetMarkers =
  OP === 'hotkey-marker' && __ENV.MARKERS_FILE ? JSON.parse(open(__ENV.MARKERS_FILE)) : null;
const observations =
  OP === 'massupdate'
    ? new SharedArray('observations', () =>
        open(__ENV.BODIES_FILE)
          .split('\n')
          .filter((line) => line.length > 0 && JSON.parse(line).resourceType === 'Observation'),
      )
    : null;

// A prime step visits the array in a scattered but fixed order, so both
// backends see the same sequence and no two requests touch one id before the
// sequence wraps around. Reduced first so the product stays an exact integer.
const STEP = 16777619;
function pick(array, n) {
  const length = array.length;
  return array[((n % length) * (STEP % length)) % length];
}

function hotPatient(id) {
  return { resourceType: 'Patient', id, active: true, birthDate: '1980-01-01' };
}

export function setup() {
  const hot = `bench-hot-${Date.now()}`;
  if (OP !== 'hotkey-marker') {
    return { hot };
  }
  if (presetMarkers) {
    // The first round starts a second after setup, so every VU is running by then.
    return { hot, markers: presetMarkers, start: Date.now() + 1000 };
  }
  // The warm-up: one delete marker per round (roadmap Step 8, ADR-aacruzgon-0024), created, then
  // deleted, so every round's PUTs race onto a marker. Enough rounds for DURATION, and two more.
  const rounds = Math.ceil((Number(DURATION.replace(/s$/, '')) * 1000) / ROUND_MS) + 2;
  const params = { headers: HEADERS, tags: { name: 'setup' }, timeout: '60s' };
  const markers = [];
  for (let round = 0; round < rounds; round++) {
    const id = `${hot}-m${round}`;
    const created = http.put(`${BASE}/Patient/${id}`, JSON.stringify(hotPatient(id)), params);
    const deleted = http.del(`${BASE}/Patient/${id}`, null, params);
    if (created.status !== 201 || (deleted.status !== 204 && deleted.status !== 200)) {
      exec.test.abort(`marker ${id}: PUT answered ${created.status}, DELETE ${deleted.status}`);
    }
    markers.push(id);
  }
  // The first round starts a second after setup, so every VU is running by then.
  return { hot, markers, start: Date.now() + 1000 };
}

export default function (data) {
  const n = exec.scenario.iterationInTest;
  const params = { headers: HEADERS, tags: { name: OP }, timeout: '60s' };

  if (OP === 'read') {
    http.get(`${BASE}/${pick(ids, n)}`, params);
  } else if (OP === 'create') {
    // POST of one resource: the server assigns the id (roadmap Step 0, Spec).
    const resource = JSON.parse(pick(bodies, n));
    delete resource.id;
    http.post(`${BASE}/${resource.resourceType}`, JSON.stringify(resource), params);
  } else if (OP === 'update') {
    // Narrative is not a search parameter here, so the indexed values stay the same. On Cassandra the
    // resources_by_type, token and URI rows still move to the new last_updated, which is in their key,
    // and leave tombstones; only the date rows stay (walkthrough.md, the index rule).
    const resource = JSON.parse(pick(bodies, n));
    resource.text = {
      status: 'generated',
      div: `<div xmlns="http://www.w3.org/1999/xhtml">benchmark update ${n}</div>`,
    };
    http.put(
      `${BASE}/${resource.resourceType}/${resource.id}`,
      JSON.stringify(resource),
      params,
    );
  } else if (SEARCH_OPS.includes(OP)) {
    http.get(`${BASE}/${pick(queries, n)}`, params);
  } else if (OP === 'hotkey') {
    // Unconditional PUTs to one id (roadmap Step 8, ADR-aacruzgon-0024).
    const resource = { resourceType: 'Patient', id: data.hot, active: true, birthDate: '1980-01-01' };
    http.put(`${BASE}/Patient/${data.hot}`, JSON.stringify(resource), params);
  } else if (OP === 'hotkey-marker') {
    // Round r starts at start + r * ROUND_MS on every VU, so the VUs' PUTs race onto marker r:
    // one revives it (201), the others update what it revived or lose the race.
    const round = exec.vu.iterationInScenario;
    const wait = data.start + round * ROUND_MS - Date.now();
    if (wait > 0) {
      sleep(wait / 1000);
    }
    if (round >= data.markers.length) {
      sleep(ROUND_MS / 1000);
      return;
    }
    const id = data.markers[round];
    const lag = Math.max(0, Date.now() - (data.start + round * ROUND_MS));
    roundLag.add(lag);
    latePuts.add(lag > ROUND_MS ? 1 : 0);
    http.put(`${BASE}/Patient/${id}`, JSON.stringify(hotPatient(id)), params);
  } else if (NAMED_SEARCH_OPS.includes(OP)) {
    http.get(`${BASE}/${pick(queries, n)}`, params);
  } else if (OP === 'massupdate') {
    // Each Observation once, in the dataset's order, with new narrative: the indexed values stay the same,
    // but on Cassandra every row keyed on last_updated moves and leaves a tombstone (resources_by_type,
    // token and URI tables). The count and the scan read only resources_by_type (walkthrough G8).
    const resource = JSON.parse(observations[n]);
    resource.text = {
      status: 'generated',
      div: `<div xmlns="http://www.w3.org/1999/xhtml">mass update ${n}</div>`,
    };
    http.put(
      `${BASE}/${resource.resourceType}/${resource.id}`,
      JSON.stringify(resource),
      params,
    );
  } else {
    exec.test.abort(`unknown operation ${OP}`);
  }
}
