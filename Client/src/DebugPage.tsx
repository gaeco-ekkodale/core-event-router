// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

import { useCallback, useEffect, useMemo, useState } from 'react'
import { api, outcomeLabel, outcomes } from './api'
import type { Decision, Outcome, Status } from './api'
import Conflicts from './Conflicts'
import FlowMap from './FlowMap'
import { phaseClass } from './flowModel'
import Nodes from './Nodes'
import RouterProgressSnackbar from './RouterProgressSnackbar'
import Batches from './Batches'
import Send from './Send'
import { num, short, time, useUseCases } from './common'

type Tab = 'map' | 'overview' | 'batches' | 'conflicts' | 'decisions' | 'nodes' | 'send'
const tabs: [Tab, string][] = [
	['map', 'Karte'],
	['overview', 'Übersicht'],
	['batches', 'Batches'],
	['conflicts', 'Konflikte'],
	['decisions', 'Entscheidungen'],
	['nodes', 'Knoten'],
	['send', 'Senden'],
]
const pretty = (json: string) => {
	try {
		return JSON.stringify(JSON.parse(json), null, 2)
	} catch {
		return json
	}
}

/** The router's debug view: what it decided and holds, and a form to send a claim. */
export default function DebugPage({ token }: { token: string | undefined }) {
	const [tab, setTab] = useState<Tab>('map')
	const [decisionModule, setDecisionModule] = useState('')
	const [conflictUseCase, setConflictUseCase] = useState('')
	const [nodeId, setNodeId] = useState('')
	const [status, setStatus] = useState<Status>()
	const [error, setError] = useState<string>()
	const { name: useCaseName } = useUseCases(token)

	const loadStatus = useCallback(async () => {
		try {
			setStatus(await api<Status>(token, 'status'))
			setError(undefined)
		} catch (e) {
			setError((e as Error).message)
		}
	}, [token])

	useEffect(() => {
		loadStatus()
		const timer = setInterval(loadStatus, 2000)
		return () => clearInterval(timer)
	}, [loadStatus])

	const modules = useMemo(
		() => [...new Set([...(status?.inboxes.map((i) => i.module) ?? []), ...(status?.counts.map((c) => c.module) ?? [])])].sort(),
		[status],
	)

	const openNode = (id: string) => {
		setNodeId(id)
		setTab('nodes')
	}

	return (
		<>
		<div className='er'>
			<header className='er-header'>
				<div className='er-title'>
					<h1>Event Router</h1>
					{status && <span className={`er-pill ${phaseClass(status.phase)}`}>{status.phase}</span>}
					{status?.detail && <span className='er-muted'>{status.detail}</span>}
					{error && <span className='er-bad'>{error}</span>}
				</div>
				<nav className='er-tabs'>
					{tabs.map(([id, label]) => (
						<button key={id} className={tab === id ? 'active' : ''} onClick={() => setTab(id)}>
							{label}
							{id === 'batches' && (status?.batchesStaging ?? 0) > 0 && <span className='er-count er-info'>{num(status?.batchesStaging)}</span>}
							{id === 'conflicts' && (status?.conflictsOpen ?? 0) > 0 && <span className='er-count er-warn'>{num(status?.conflictsOpen)}</span>}
						</button>
					))}
				</nav>
			</header>
			{tab === 'map' && (
				<FlowMap
					token={token}
					onModule={(module) => {
						setDecisionModule(module)
						setTab('decisions')
					}}
				/>
			)}
			{tab === 'overview' && status && <Overview status={status} />}
			{tab === 'decisions' && <Decisions token={token} modules={modules} module={decisionModule} setModule={setDecisionModule} />}
			{tab === 'batches' && (
				<Batches
					token={token}
					onConflicts={(useCase) => {
						setConflictUseCase(useCase)
						setTab('conflicts')
					}}
				/>
			)}
			{tab === 'conflicts' && <Conflicts token={token} useCase={conflictUseCase} setUseCase={setConflictUseCase} onNode={openNode} />}
			{tab === 'nodes' && <Nodes token={token} nodeId={nodeId} onNode={openNode} />}
			{tab === 'send' && <Send token={token} />}
		</div>
		{/* Outside .er, whose button styles it does not take; on every tab. */}
		<RouterProgressSnackbar useCaseName={useCaseName} />
		</>
	)
}

function Overview({ status }: { status: Status }) {
	const byModule = new Map<string, Partial<Record<Outcome, number>>>()
	status.counts.forEach((c) => byModule.set(c.module, { ...byModule.get(c.module), [c.outcome]: c.count }))
	return (
		<>
			<div className='er-grid'>
				<section className='er-card'>
					<h2>Projektionen</h2>
					<table>
						<thead>
							<tr><th>Quelle</th><th>Stand</th><th className='num'>Offen</th><th className='num'>Position</th></tr>
						</thead>
						<tbody>
							{status.projections.map((p) => (
								<tr key={p.name}>
									<td>{p.name}</td>
									<td className={p.caughtUp ? 'er-ok' : 'er-warn'}>
										{p.caughtUp ? 'aufgeholt' : p.rebuilding ? 'baut neu auf' : 'liest'}
									</td>
									<td className='num'>{p.pending}</td>
									<td className='num'>{p.applied}</td>
								</tr>
							))}
						</tbody>
					</table>
				</section>
				<section className='er-card'>
					<h2>Batches und Konflikte</h2>
					<dl>
						<dt>Batches, die sammeln</dt><dd className={(status.batchesStaging ?? 0) > 0 ? 'er-info' : ''}>{num(status.batchesStaging)}</dd>
						<dt>Batches angewendet</dt><dd>{num(status.batchesApplied)}</dd>
						<dt>Batches abgelehnt</dt><dd className={(status.batchesRejected ?? 0) > 0 ? 'er-bad' : ''}>{num(status.batchesRejected)}</dd>
						<dt>Offene Konflikte</dt><dd className={(status.conflictsOpen ?? 0) > 0 ? 'er-warn' : ''}>{num(status.conflictsOpen)}</dd>
						<dt>Übersprungen (unbekannter Typ)</dt><dd className={(status.skippedUnknown ?? 0) > 0 ? 'er-warn' : ''}>{num(status.skippedUnknown)}</dd>
						<dt>Übersprungen (unlesbar)</dt><dd className={(status.skippedUnreadable ?? 0) > 0 ? 'er-warn' : ''}>{num(status.skippedUnreadable)}</dd>
					</dl>
				</section>
				<section className='er-card'>
					<h2>Bestand im Router</h2>
					<dl>
						<dt>Knoten</dt><dd>{status.store.nodes}</dd>
						<dt>Relationen</dt><dd>{status.store.relations}</dd>
					</dl>
					<p className='er-muted'>{status.lastBatchAt ? `Zuletzt gelesen: ${new Date(status.lastBatchAt).toLocaleString()}` : 'Noch nichts gelesen.'}</p>
					{status.lastError && <p className='er-bad'>{status.lastError}</p>}
				</section>
			</div>
			<section className='er-card'>
				<h2>Eingangs-Topics</h2>
				<table>
					<thead>
						<tr><th>Modul</th><th>Topic</th><th className='num'>Ende</th><th className='num'>Gelesen</th><th className='num'>Rückstand</th></tr>
					</thead>
					<tbody>
						{status.inboxes.length === 0 && <tr><td colSpan={5} className='er-muted'>Noch kein Eingangs-Topic.</td></tr>}
						{status.inboxes.map((i) => (
							<tr key={`${i.topic}-${i.partition}`}>
								<td>{i.module}</td>
								<td className='mono'>{i.topic}</td>
								<td className='num'>{i.end}</td>
								<td className='num'>{i.read}</td>
								<td className={`num ${i.lag > 0 ? 'er-warn' : ''}`}>{i.lag}</td>
							</tr>
						))}
					</tbody>
				</table>
			</section>
			{status.useCasesDeleted.length > 0 && (
				<section className='er-card'>
					<h2>Gelöschte Use Cases</h2>
					<table>
						<thead>
							<tr><th>Zeit</th><th>Use Case</th><th>Stand</th><th className='num'>Knoten</th><th className='num'>Relationen</th><th className='num'>Konflikte</th><th className='num'>Batches</th><th className='num'>Tombstones</th></tr>
						</thead>
						<tbody>
							{status.useCasesDeleted.map((d) => (
								<tr key={`${d.useCase}-${d.requestedAt}`}>
									<td>{new Date(d.requestedAt).toLocaleString()}</td>
									<td className='mono'>{d.useCase}</td>
									<td className={d.status === 'done' ? 'er-ok' : 'er-info'}>
										{d.status === 'pending' ? 'wartet' : d.status === 'cleared' ? 'Topic wird gelöscht' : d.topicDeleted ? 'entfernt, Topic gelöscht' : 'entfernt'}
									</td>
									<td className='num'>{num(d.nodes)}</td>
									<td className='num'>{num(d.relations)}</td>
									<td className='num'>{num(d.conflicts)}</td>
									<td className='num'>{num(d.batches)}{d.rejectedBatches > 0 && <span className='er-muted'> (+{num(d.rejectedBatches)} abgelehnt)</span>}</td>
									<td className='num'>{num(d.tombstones)}</td>
								</tr>
							))}
						</tbody>
					</table>
				</section>
			)}
			<section className='er-card'>
				<h2>Entscheidungen seit dem Start</h2>
				<table>
					<thead>
						<tr><th>Modul</th>{outcomes.map((o) => <th key={o} className='num'>{outcomeLabel[o]}</th>)}</tr>
					</thead>
					<tbody>
						{byModule.size === 0 && <tr><td colSpan={outcomes.length + 1} className='er-muted'>Noch nichts entschieden.</td></tr>}
						{[...byModule].map(([module, counts]) => (
							<tr key={module}>
								<td>{module}</td>
								{outcomes.map((o) => <td key={o} className={`num er-o-${o}`}>{counts[o] ?? 0}</td>)}
							</tr>
						))}
					</tbody>
				</table>
			</section>
		</>
	)
}

function Decisions({
	token,
	modules,
	module,
	setModule,
}: {
	token: string | undefined
	modules: string[]
	module: string
	setModule: (module: string) => void
}) {
	const [outcome, setOutcome] = useState('')
	const [search, setSearch] = useState('')
	const [live, setLive] = useState(true)
	const [decisions, setDecisions] = useState<Decision[]>([])
	const [selected, setSelected] = useState<Decision>()

	const load = useCallback(async () => {
		const query = new URLSearchParams({ module, outcome, search, limit: '300' })
		try {
			setDecisions(await api<Decision[]>(token, `decisions?${query}`))
		} catch {
			// The header shows why the API is not reachable.
		}
	}, [token, module, outcome, search])

	useEffect(() => {
		load()
		if (!live) return
		const timer = setInterval(load, 2000)
		return () => clearInterval(timer)
	}, [load, live])

	return (
		<>
			<div className='er-filters'>
				<select value={module} onChange={(e) => setModule(e.target.value)}>
					<option value=''>Alle Module</option>
					{(module && !modules.includes(module) ? [...modules, module] : modules).map((m) => <option key={m}>{m}</option>)}
				</select>
				<select value={outcome} onChange={(e) => setOutcome(e.target.value)}>
					<option value=''>Alle Ergebnisse</option>
					{outcomes.map((o) => <option key={o} value={o}>{outcomeLabel[o]}</option>)}
				</select>
				<input type='search' placeholder='Suche in Key, Grund, Event-ID, Body' value={search} onChange={(e) => setSearch(e.target.value)} />
				<label className='er-check'><input type='checkbox' checked={live} onChange={(e) => setLive(e.target.checked)} /> live</label>
			</div>
			<table className='er-clickable'>
				<thead>
					<tr><th>Zeit</th><th>Modul</th><th>Typ</th><th>Key</th><th>Ergebnis</th><th>Grund</th></tr>
				</thead>
				<tbody>
					{decisions.length === 0 && <tr><td colSpan={6} className='er-muted'>Keine Entscheidungen.</td></tr>}
					{decisions.map((d) => (
						<tr key={`${d.topic}-${d.offset}-${d.eventId}`} className={selected === d ? 'selected' : ''} onClick={() => setSelected(d)}>
							<td>{time(d.at)}</td>
							<td>{d.module}</td>
							<td>{d.eventType}{(d.events ?? 1) > 1 && <span className='er-muted'> ({num(d.events)} Events)</span>}</td>
							<td className='mono'>{short(d.key, 14)}</td>
							<td className={`er-o-${d.outcome}`}>{outcomeLabel[d.outcome] ?? d.outcome}{d.published > 0 && <span className='er-muted'> ({d.published})</span>}</td>
							<td>{short(d.reason, 120)}</td>
						</tr>
					))}
				</tbody>
			</table>
			{selected && (
				<section className='er-card er-detail'>
					<h3 className={`er-o-${selected.outcome}`}>{outcomeLabel[selected.outcome] ?? selected.outcome} · {selected.eventType}</h3>
					<dl>
						<dt>Modul</dt><dd>{selected.module}</dd>
						<dt>Topic</dt><dd className='mono'>{selected.topic ? `${selected.topic} @ ${selected.offset}` : '–'}</dd>
						<dt>Events</dt><dd>{num(selected.events ?? 1)}</dd>
						<dt>Event-ID</dt><dd className='mono'>{selected.eventId}</dd>
						<dt>Use Case</dt><dd className='mono'>{selected.useCase}</dd>
						<dt>Key</dt><dd className='mono'>{selected.key}</dd>
						<dt>Grund</dt><dd>{selected.reason ?? '–'}</dd>
						<dt>Gesendet</dt><dd>{selected.published} Nachricht(en)</dd>
					</dl>
					<pre>{pretty(selected.body)}</pre>
				</section>
			)}
		</>
	)
}
