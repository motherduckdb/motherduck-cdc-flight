import { test } from 'node:test';
import assert from 'node:assert/strict';
import { COMMANDS, FLIGHTS, flightIn, mergeFlights } from './flights.ts';
import { FLIGHT_KEYS } from './actions.ts';

const row = (source_id: string, command: string, flight_id: string) => ({ source_id, command, flight_id });

test('unbundled, nothing is injected', () => assert.deepEqual(FLIGHTS, {}));

test('every Flight kind has its cdc_ops.flights command', () => {
  assert.deepEqual(Object.keys(COMMANDS).sort(), Object.keys(FLIGHT_KEYS).sort());
});

test('a source with cdc_ops.flights rows takes its action Flights from them only', () => {
  const injected = { shop: { table_action: 'old-ta', epoch: 'old-ep' } };
  const rows = [row('shop', 'apply', 'ap'), row('shop', 'ingest', 'in'), row('shop', 'table-action', 'ta'), row('shop', 'table-membership', 'tm')];
  // epoch isn't in the rows (not deployed): the injected id is stale, so it's gone
  assert.deepEqual(mergeFlights(injected, rows), { shop: { table_action: 'ta', table_membership: 'tm' } });
});

test('a source without rows keeps the injected ids; one with only non-action rows has none', () => {
  const merged = mergeFlights({ old: { quarantine: 'q' }, shop: { table_action: 'x' } }, [row('shop', 'apply', 'ap')]);
  assert.deepEqual(merged, { shop: {}, old: { quarantine: 'q' } });
  assert.equal(flightIn(merged, 'old', 'quarantine'), 'q');
  assert.equal(flightIn(merged, 'shop', 'table_action'), null);
  assert.equal(flightIn(merged, null, 'table_action'), null);
});

test('no rows (an empty table, or the query failed) means the injected ids', () => {
  const injected = { shop: { table_action: 'x' } };
  assert.deepEqual(mergeFlights(injected, []), injected);
  assert.notEqual(mergeFlights(injected, [])['shop'], injected.shop); // a copy
});
