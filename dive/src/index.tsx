/**
 * The CDC operations Dive (the 2026-11-10 design): replication status organized around
 * sources and tables, read from the share of `cdc_ops` only (docs/dive.md). Overview lists
 * every source with its tables, problems first; a source opens its Source page; a table
 * opens the drawer. The view lives in useDiveState, so a copied link reopens it.
 * Only the Flights' owner can act, through the action panel (src/action.tsx).
 */
import { ActionProvider, RefreshLine } from './action';
import { ErrorBoundary, ErrorPanel } from './errors';
import { Drawer } from './screens/drawer';
import { AiChatNote, OpsDatabase } from './screens/agent';
import { opsDatabase } from './agent';
import { Overview, Sources } from './screens/overview';
import { SourcePage } from './screens/source';
import { LogsPage } from './screens/logs';
import { Help } from './screens/help';
import { SetupPage } from './setup/view';
import { useView, type View } from './kit';
import { caps, CSS, navTab } from './theme';

// The cdc_ops share, declared as a share, as a literal (src/share.test.ts checks it against
// share.ts); scripts/deploy_dive.py replaces the placeholder with the share's URL.
export const REQUIRED_DATABASES = [{ type: 'share', path: 'md:_share/cdc_ops/REPLACE_WITH_SHARE_ID', alias: 'ops' }];

const TABS: { key: View; label: string }[] = [
  { key: 'overview', label: 'Overview' },
  { key: 'sources', label: 'Sources' },
  { key: 'help', label: 'Help' },
];

export default function CdcOperations() {
  const v = useView();
  const tab = v.view === 'source' || v.view === 'logs' ? 'sources' : v.view === 'tables' || v.view === 'activity' || v.view === 'setup' ? 'overview' : v.view;
  return (
    <div className="ops">
      <style>{CSS}</style>
      <OpsDatabase.Provider value={opsDatabase(REQUIRED_DATABASES[0].path)}>
      <ActionProvider>
      <div className="page" style={{ maxWidth: 1360, margin: '0 auto', padding: '28px 40px 72px', display: 'flex', flexDirection: 'column', gap: 22 }}>
        <header style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'center', justifyContent: 'space-between', gap: 16 }}>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
            <h1 style={{ margin: 0, fontWeight: 400, ...caps(15, 0.16) }}>Postgres → MotherDuck replication</h1>
            {tab === 'overview' ? <AiChatNote /> : null}
            <RefreshLine />
          </div>
          <nav aria-label="Sections" style={{ display: 'flex', gap: 8, flexWrap: 'wrap' }}>
            {TABS.map((t) => (
              <button key={t.key} type="button" aria-current={tab === t.key ? 'page' : undefined} onClick={() => v.go(t.key)} style={navTab(tab === t.key)}>{t.label}</button>
            ))}
          </nav>
        </header>
        <ErrorBoundary key={`${v.view}:${v.source ?? ''}`}>
          {v.view === 'overview' || v.view === 'tables' || v.view === 'activity' ? <Overview /> : null}
          {v.view === 'sources' ? <Sources /> : null}
          {v.view === 'source' ? <SourcePage /> : null}
          {v.view === 'logs' ? <LogsPage /> : null}
          {v.view === 'help' ? <Help /> : null}
          {v.view === 'setup' ? <SetupPage /> : null}
        </ErrorBoundary>
      </div>
      <ErrorBoundary key={v.table ?? ''}>
        <Drawer />
      </ErrorBoundary>
      </ActionProvider>
      </OpsDatabase.Provider>
      <ErrorPanel />
    </div>
  );
}
