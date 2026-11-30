/**
 * Test-only stand-in for `@motherduck/react-sql-query` (src/loading.test.ts): each query
 * answers whatever `globalThis.__answer(sql)` returns, and the Dive state is
 * `globalThis.__diveState`. It renders a screen in one fixed query state, with no fetch.
 */
type Row = Record<string, unknown>;
export type StubAnswer = { data?: Row[]; isLoading?: boolean; error?: Error };
const g = globalThis as unknown as { __answer?: (sql: string) => StubAnswer; __diveState?: Record<string, unknown> };

export function useSQLQuery(sql: string, options?: { enabled?: boolean }) {
  // a disabled query has no answer, as on the platform
  const a: StubAnswer = options?.enabled === false ? {} : g.__answer?.(sql) ?? { data: [] };
  return {
    data: a.data,
    isLoading: a.isLoading ?? false,
    isSuccess: a.data !== undefined && !a.error,
    isError: a.error !== undefined,
    isPlaceholderData: false,
    error: a.error ?? null,
    refetch: () => {},
    exportAs: async () => {},
    status: a.error ? 'error' : a.data !== undefined ? 'success' : a.isLoading ? 'loading' : 'idle',
  };
}

export function useDiveState<T>(key: string, initial: T): [T, (value: T | undefined) => void] {
  const v = g.__diveState?.[key];
  return [(v === undefined ? initial : v) as T, () => {}];
}

export const useExport = () => ({ exportQuery: async () => {} });
export const useRunFlight = () => ({ run: () => {}, runAsync: async () => ({}), mutate: () => {}, mutateAsync: async () => ({}), data: undefined, isPending: false, error: null });
export const useFlightRun = () => ({ data: undefined, isLoading: false, error: null });
