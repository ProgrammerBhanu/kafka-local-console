import assert from 'node:assert/strict';
import test from 'node:test';

import {
  DEFAULT_LAYOUT_STATE,
  LAYOUT_PANE_BOUNDS,
  LAYOUT_STORAGE_KEY,
  clampPaneWidth,
  normalizeLayoutState,
  parseLayoutState,
  serializeLayoutState
} from '../public/layout-state.js';

test('exposes immutable layout defaults and pane bounds', () => {
  assert.equal(LAYOUT_STORAGE_KEY, 'messaging-local-console.layout.v1');
  assert.deepEqual(DEFAULT_LAYOUT_STATE, {
    sidebarWidth: 310,
    rightPaneWidth: 370,
    rightPaneCollapsed: false,
    producerPaneWidth: 370,
    producerPaneCollapsed: false
  });
  assert.deepEqual(LAYOUT_PANE_BOUNDS, {
    sidebar: { min: 240, max: 520, fallback: 310 },
    rightPane: { min: 280, max: 720, fallback: 370 },
    producerPane: { min: 280, max: 720, fallback: 370 }
  });
  assert.equal(Object.isFrozen(DEFAULT_LAYOUT_STATE), true);
  assert.equal(Object.isFrozen(LAYOUT_PANE_BOUNDS), true);
  assert.equal(Object.isFrozen(LAYOUT_PANE_BOUNDS.sidebar), true);
  assert.equal(Object.isFrozen(LAYOUT_PANE_BOUNDS.rightPane), true);
  assert.equal(Object.isFrozen(LAYOUT_PANE_BOUNDS.producerPane), true);
});

test('clamps pane widths and returns whole CSS pixels', () => {
  const bounds = { min: 200, max: 600, fallback: 320 };

  assert.equal(clampPaneWidth(100, bounds), 200);
  assert.equal(clampPaneWidth(700, bounds), 600);
  assert.equal(clampPaneWidth(377.6, bounds), 378);
  assert.equal(clampPaneWidth('412', bounds), 412);
  assert.equal(clampPaneWidth('not-a-width', bounds), 320);
  assert.equal(clampPaneWidth('', bounds), 320);
  assert.equal(clampPaneWidth(null, bounds), 320);
});

test('clamps malformed bounds and their fallback safely', () => {
  assert.equal(clampPaneWidth(500, { min: 300, max: 200 }), 300);
  assert.equal(clampPaneWidth(undefined, {
    min: 300,
    max: 400,
    fallback: 900
  }), 400);
  assert.equal(clampPaneWidth(undefined), 0);
});

test('normalizes sidebar, shared detail, and Producer pane layout independently', () => {
  assert.deepEqual(normalizeLayoutState({
    sidebarWidth: 100,
    rightPaneWidth: 1200,
    rightPaneCollapsed: true,
    producerPaneWidth: 100,
    producerPaneCollapsed: false,
    ignored: 'field'
  }), {
    sidebarWidth: 240,
    rightPaneWidth: 720,
    rightPaneCollapsed: true,
    producerPaneWidth: 280,
    producerPaneCollapsed: false
  });

  assert.deepEqual(normalizeLayoutState({
    sidebarWidth: '418.7',
    rightPaneWidth: '355',
    producerPaneWidth: '612.4',
    producerPaneCollapsed: true
  }), {
    sidebarWidth: 419,
    rightPaneWidth: 355,
    rightPaneCollapsed: false,
    producerPaneWidth: 612,
    producerPaneCollapsed: true
  });
});

test('uses normalized fallbacks for missing or invalid persisted fields', () => {
  const fallback = {
    sidebarWidth: 440,
    rightPaneWidth: 640,
    rightPaneCollapsed: true,
    producerPaneWidth: 460,
    producerPaneCollapsed: true
  };

  assert.deepEqual(normalizeLayoutState({
    sidebarWidth: 'invalid',
    rightPaneWidth: null,
    rightPaneCollapsed: 'false',
    producerPaneWidth: undefined,
    producerPaneCollapsed: 'false'
  }, fallback), fallback);

  assert.deepEqual(normalizeLayoutState(null, fallback), fallback);
  assert.deepEqual(normalizeLayoutState([], fallback), fallback);
});

test('parses persisted state safely and falls back after corruption', () => {
  assert.deepEqual(parseLayoutState(JSON.stringify({
    sidebarWidth: 360,
    rightPaneWidth: 500,
    rightPaneCollapsed: true,
    producerPaneWidth: 610,
    producerPaneCollapsed: true
  })), {
    sidebarWidth: 360,
    rightPaneWidth: 500,
    rightPaneCollapsed: true,
    producerPaneWidth: 610,
    producerPaneCollapsed: true
  });

  assert.deepEqual(parseLayoutState('{broken json'), DEFAULT_LAYOUT_STATE);
  assert.deepEqual(parseLayoutState('null'), DEFAULT_LAYOUT_STATE);
  assert.deepEqual(parseLayoutState('[300, 400, true]'), DEFAULT_LAYOUT_STATE);
  assert.deepEqual(parseLayoutState(null), DEFAULT_LAYOUT_STATE);
  assert.deepEqual(parseLayoutState('   '), DEFAULT_LAYOUT_STATE);
});

test('loads existing version-1 layout records without Producer pane fields', () => {
  assert.deepEqual(parseLayoutState(JSON.stringify({
    sidebarWidth: 345,
    rightPaneWidth: 490,
    rightPaneCollapsed: true
  })), {
    sidebarWidth: 345,
    rightPaneWidth: 490,
    rightPaneCollapsed: true,
    producerPaneWidth: 370,
    producerPaneCollapsed: false
  });
});

test('serializes a canonical normalized state and round-trips it', () => {
  const serialized = serializeLayoutState({
    rightPaneCollapsed: true,
    rightPaneWidth: 10,
    producerPaneCollapsed: true,
    producerPaneWidth: 999,
    sidebarWidth: 999,
    extra: 'discarded'
  });

  assert.equal(serialized, JSON.stringify({
    sidebarWidth: 520,
    rightPaneWidth: 280,
    rightPaneCollapsed: true,
    producerPaneWidth: 720,
    producerPaneCollapsed: true
  }));
  assert.deepEqual(parseLayoutState(serialized), {
    sidebarWidth: 520,
    rightPaneWidth: 280,
    rightPaneCollapsed: true,
    producerPaneWidth: 720,
    producerPaneCollapsed: true
  });
});
