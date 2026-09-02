export const LAYOUT_STORAGE_KEY = 'messaging-local-console.layout.v1';

export const LAYOUT_PANE_BOUNDS = Object.freeze({
  sidebar: Object.freeze({
    min: 240,
    max: 520,
    fallback: 310
  }),
  rightPane: Object.freeze({
    min: 280,
    max: 720,
    fallback: 370
  }),
  producerPane: Object.freeze({
    min: 280,
    max: 720,
    fallback: 370
  })
});

export const DEFAULT_LAYOUT_STATE = Object.freeze({
  sidebarWidth: LAYOUT_PANE_BOUNDS.sidebar.fallback,
  rightPaneWidth: LAYOUT_PANE_BOUNDS.rightPane.fallback,
  rightPaneCollapsed: false,
  producerPaneWidth: LAYOUT_PANE_BOUNDS.producerPane.fallback,
  producerPaneCollapsed: false
});

function finiteNumber(value) {
  if (
    value == null
    || typeof value === 'boolean'
    || (typeof value === 'string' && !value.trim())
  ) {
    return null;
  }

  const numeric = Number(value);
  return Number.isFinite(numeric) ? numeric : null;
}

function normalizedBounds(bounds) {
  const source = bounds && typeof bounds === 'object' && !Array.isArray(bounds)
    ? bounds
    : {};
  const minimum = finiteNumber(source.min) ?? 0;
  const maximumCandidate = finiteNumber(source.max);
  const maximum = maximumCandidate == null
    ? Number.MAX_SAFE_INTEGER
    : Math.max(minimum, maximumCandidate);
  const fallbackCandidate = finiteNumber(source.fallback);
  const fallback = fallbackCandidate == null ? minimum : fallbackCandidate;

  return {
    min: minimum,
    max: maximum,
    fallback
  };
}

/**
 * Clamp a pane width to a safe whole-pixel range.
 *
 * Invalid values use the supplied fallback, which is itself clamped. Keeping
 * this helper independent of the DOM makes pointer-resize logic easy to test.
 */
export function clampPaneWidth(value, bounds = {}) {
  const { min, max, fallback } = normalizedBounds(bounds);
  const numeric = finiteNumber(value) ?? fallback;

  return Math.round(Math.min(max, Math.max(min, numeric)));
}

function normalizedCollapsed(value, fallback = false) {
  return typeof value === 'boolean' ? value : Boolean(fallback);
}

/**
 * Return the canonical, persistence-safe layout shape.
 */
export function normalizeLayoutState(value, fallback = DEFAULT_LAYOUT_STATE) {
  const source = value && typeof value === 'object' && !Array.isArray(value)
    ? value
    : {};
  const fallbackSource = fallback
    && typeof fallback === 'object'
    && !Array.isArray(fallback)
    ? fallback
    : DEFAULT_LAYOUT_STATE;

  const fallbackSidebarWidth = clampPaneWidth(
    fallbackSource.sidebarWidth,
    LAYOUT_PANE_BOUNDS.sidebar
  );
  const fallbackRightPaneWidth = clampPaneWidth(
    fallbackSource.rightPaneWidth,
    LAYOUT_PANE_BOUNDS.rightPane
  );
  const fallbackRightPaneCollapsed = normalizedCollapsed(
    fallbackSource.rightPaneCollapsed,
    DEFAULT_LAYOUT_STATE.rightPaneCollapsed
  );
  const fallbackProducerPaneWidth = clampPaneWidth(
    fallbackSource.producerPaneWidth,
    LAYOUT_PANE_BOUNDS.producerPane
  );
  const fallbackProducerPaneCollapsed = normalizedCollapsed(
    fallbackSource.producerPaneCollapsed,
    DEFAULT_LAYOUT_STATE.producerPaneCollapsed
  );

  return {
    sidebarWidth: clampPaneWidth(source.sidebarWidth, {
      ...LAYOUT_PANE_BOUNDS.sidebar,
      fallback: fallbackSidebarWidth
    }),
    rightPaneWidth: clampPaneWidth(source.rightPaneWidth, {
      ...LAYOUT_PANE_BOUNDS.rightPane,
      fallback: fallbackRightPaneWidth
    }),
    rightPaneCollapsed: normalizedCollapsed(
      source.rightPaneCollapsed,
      fallbackRightPaneCollapsed
    ),
    producerPaneWidth: clampPaneWidth(source.producerPaneWidth, {
      ...LAYOUT_PANE_BOUNDS.producerPane,
      fallback: fallbackProducerPaneWidth
    }),
    producerPaneCollapsed: normalizedCollapsed(
      source.producerPaneCollapsed,
      fallbackProducerPaneCollapsed
    )
  };
}

/**
 * Parse localStorage content without allowing malformed data to escape.
 */
export function parseLayoutState(serialized, fallback = DEFAULT_LAYOUT_STATE) {
  if (typeof serialized !== 'string' || !serialized.trim()) {
    return normalizeLayoutState({}, fallback);
  }

  try {
    return normalizeLayoutState(JSON.parse(serialized), fallback);
  } catch {
    return normalizeLayoutState({}, fallback);
  }
}

/**
 * Serialize only the supported canonical fields.
 */
export function serializeLayoutState(value) {
  return JSON.stringify(normalizeLayoutState(value));
}
