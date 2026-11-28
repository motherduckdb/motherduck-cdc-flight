// What the Dive says about itself outside its screens. scripts/deploy_dive.py reads
// DESCRIPTION from this file (one double-quoted line, parsed as JSON) and writes it as the
// Dive's description, so it changes with the code it describes. scripts/bundle-dive.ts puts
// AGENT_POINTER at the top of the bundle, for an agent reading the Dive's code.

export const DESCRIPTION = "Postgres → MotherDuck replication (CDC) operations, read from the cdc_ops share: every source and table, problems first. The owner can run actions (pause, resync, recover a slot, …), each previewed first. To operate through the agent, open the Help tab and read the Agent guide first: act only through the action Flights it lists.";

export const AGENT_POINTER = 'Operating instructions for agents: the Help tab, and the Agent guide query (src/agent.ts RULES). Act only through the action Flights it lists.';
