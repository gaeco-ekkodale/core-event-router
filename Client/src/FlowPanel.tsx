// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

// What the flow map tells about one node or edge: a few lines on hover, everything in the panel on click.

import type { ReactNode } from 'react'
import { outcomeLabel, outcomes } from './api'
import type { FlowRead, FlowTopic } from './api'
import {
	FOLD,
	ago,
	appName,
	behindOf,
	clock,
	compact,
	duration,
	estimate,
	inboxRead,
	kindLabel,
	num,
	phaseClass,
	phaseHealth,
	phaseLabel,
	projectionLabel,
	rate,
	readHealth,
	readText,
	readerHealth,
	refusal,
	shortTopic,
	topicHealth,
	topicLabel,
	worse,
	writerHealth,
} from './flowModel'
import type { Health, Model, Read, ReaderApp } from './flowModel'

/** What a key on the map stands for. */
export type Target =
	| { kind: 'router' }
	| { kind: 'writer'; app: string; topics: FlowTopic[] }
	| { kind: 'topic'; t: FlowTopic }
	| { kind: 'fold'; topics: FlowTopic[] }
	| { kind: 'reader'; r: ReaderApp }
	| { kind: 'read'; app: string; reads: Read[]; topics: FlowTopic[] }

export function target(key: string, m: Model, folded: FlowTopic[]): Target | null {
	const { flow } = m
	const topicOf = (topic: string) => flow.topics.find((t) => t.topic === topic)
	const edge = key.indexOf('>')
	if (edge >= 0) {
		const from = key.slice(0, edge)
		const to = key.slice(edge + 1)
		// Writing: what the topic holds.
		if (!to.startsWith('r:') && to !== 'router') return target(to, m, folded)
		const app = to === 'router' ? flow.router.module : to.slice(4)
		const id = from.slice(2)
		const topics = id === FOLD ? folded : [topicOf(id)].filter((t): t is FlowTopic => !!t)
		const reads = topics.flatMap((t) => (m.readsOf.get(t.topic) ?? []).filter((x) => x.group.app === app))
		// The router's own inbox reads without a group on the broker: what the router counted.
		if (reads.length === 0) return target(from, m, folded)
		return { kind: 'read', app, reads, topics }
	}
	if (key === 'router') return { kind: 'router' }
	if (key === `t:${FOLD}`) return { kind: 'fold', topics: folded }
	if (key.startsWith('t:')) {
		const t = topicOf(key.slice(2))
		return t ? { kind: 'topic', t } : null
	}
	if (key.startsWith('w:')) {
		const app = key.slice(2)
		return { kind: 'writer', app, topics: flow.topics.filter((t) => t.writer === app && (t.kind === 'package' || t.kind === 'other')) }
	}
	if (key.startsWith('r:')) {
		const r = m[key.slice(2, 3) as 'p' | 'm'].find((x) => x.app === key.slice(4))
		return r ? { kind: 'reader', r } : null
	}
	return null
}

const H = ({ health, children }: { health: Health; children: ReactNode }) => <span className={`er-h-text er-h-${health}`}>{children}</span>
/** The reader's state in one phrase. */
function readerPhrase(r: ReaderApp): ReactNode {
	const reads = [...r.reads.values()].flat().map((x) => x.read)
	const h = readerHealth(r)
	const { lag, slowest } = behindOf(reads)
	if (lag > 0) return <H health={h}>{num(lag)} zurück · {slowest != null ? `~${duration(slowest)}` : 'holt nicht auf'}</H>
	if (h === 'ok') return <H health='ok'>aktuell</H>
	return <H health={h}>{r.groups.some((g) => g.error) ? 'keine Rechte' : 'nicht messbar'}</H>
}

/** At most four lines next to the pointer. */
export function Brief({ target: tg, m }: { target: Target; m: Model }) {
	const { flow } = m
	const { router } = flow
	let title: ReactNode
	const lines: ReactNode[] = []
	switch (tg.kind) {
		case 'router': {
			title = <>Event Router · <span className={phaseClass(router.phase)}>{phaseLabel[router.phase] ?? router.phase}</span></>
			lines.push(`${rate(router.perSecond)} · ${num(router.store.nodes)} Knoten · ${num(router.store.relations)} Relationen`)
			const waits = router.waiting ?? []
			if (waits.length > 0) lines.push(<H health='stalled'>wartet auf {waits.map((w) => projectionLabel[w.projection] + (w.rebuilding ? ' (Neuaufbau)' : '')).join(', ')}</H>)
			break
		}
		case 'writer': {
			const written = tg.topics.reduce((s, t) => s + (t.writeRate ?? 0), 0)
			title = appName(tg.app, flow)
			lines.push(`schreibt ${tg.topics.length} ${tg.topics.length === 1 ? 'Topic' : 'Topics'}${written > 0 ? ` · ${rate(written)}` : ''}`)
			break
		}
		case 'topic': {
			const t = tg.t
			title = topicLabel(t)
			if (t.deleted) lines.push(<span className='er-muted'>Use Case gelöscht</span>)
			if (t.error) lines.push(<H health={topicHealth(t, m)}>{refusal(t.error)}</H>)
			else lines.push(`${num(t.end)} Nachrichten${(t.writeRate ?? 0) > 0 ? ` · ${rate(t.writeRate ?? 0)}` : ''}`)
			const reads = m.readsOf.get(t.topic) ?? []
			const own = reads.length === 0 ? inboxRead(t) : null
			if (own) lines.push(<H health={readHealth(own)}>Router: {readText(own)}</H>)
			else if (reads.length > 0) {
				const behind = reads.filter((x) => (x.read.lag ?? 0) > 0).length
				lines.push(`${reads.length} ${reads.length === 1 ? 'Leser' : 'Leser'}${behind > 0 ? `, ${behind} zurück` : ', alle aktuell'}`)
			}
			const w = m.waiting.get(t.topic)
			if (w) lines.push(<H health='stalled'>Router wartet{w.rebuilding ? ' auf einen Neuaufbau' : ''}</H>)
			break
		}
		case 'fold': {
			const end = tg.topics.reduce((s, t) => s + (t.end ?? 0), 0)
			title = `Stand · ${tg.topics.length} Use Cases`
			lines.push(`${num(end)} Nachrichten`)
			break
		}
		case 'reader':
			title = appName(tg.r.app, flow)
			lines.push(readerPhrase(tg.r))
			lines.push(`${tg.r.groups.length} ${tg.r.groups.length === 1 ? 'Gruppe' : 'Gruppen'} · liest ${tg.r.reads.size} ${tg.r.reads.size === 1 ? 'Topic' : 'Topics'}`)
			break
		case 'read': {
			const w = tg.reads.map((x) => x.read).sort((a, b) => (b.lag ?? -1) - (a.lag ?? -1))[0]
			title = `${appName(tg.app, flow)} liest ${tg.topics.length === 1 ? topicLabel(tg.topics[0]) : `${tg.topics.length} Topics`}`
			lines.push(<H health={readHealth(w)}>{readText(w)}</H>)
			break
		}
	}
	return (
		<>
			<div className='er-tip-title'>{title}</div>
			{lines.slice(0, 2).map((l, i) => (
				<div key={i}>{l}</div>
			))}
			<div className='er-muted'>Klick: Details</div>
		</>
	)
}

export interface PanelActions {
	onModule: (module: string) => void
	onFilter: (query: string) => void
	onUnfold: () => void
	onClose: () => void
}

/** Everything about one node or edge, in the panel at the side. */
export function Details({ target: tg, m, actions }: { target: Target; m: Model; actions: PanelActions }) {
	const { flow } = m
	const { router } = flow
	const label = (topic: string) => {
		const t = flow.topics.find((x) => x.topic === topic)
		return t ? topicLabel(t) : topic
	}
	const only = (query: string, name = query) => (
		<button type='button' className='er-link' onClick={() => actions.onFilter(query)}>
			Nur {name} zeigen
		</button>
	)
	let title: ReactNode
	let health: Health = 'none'
	let body: ReactNode = null

	switch (tg.kind) {
		case 'router': {
			const groups = flow.groups.filter((g) => g.app === router.module)
			const reads = groups.flatMap((g) => g.topics).sort((a, b) => (b.lag ?? -1) - (a.lag ?? -1))
			const waits = router.waiting ?? []
			const states = flow.topics.filter((t) => t.kind === 'state')
			title = 'Event Router'
			health = phaseHealth(router.phase)
			body = (
				<>
					<p>
						<span className={`er-pill ${phaseClass(router.phase)}`}>{phaseLabel[router.phase] ?? router.phase}</span>
						{router.detail && <span className='er-muted'> {router.detail}</span>}
					</p>
					<dl>
						<dt>Durchsatz</dt><dd>{rate(router.perSecond)}</dd>
						<dt>Letzter Batch</dt>
						<dd>{router.lastBatch ? `${num(router.lastBatch.claims)} Events in ${num(router.lastBatch.ms)} ms, ${clock(router.lastBatch.at)}` : 'noch keiner'}</dd>
						<dt>Knoten</dt><dd>{num(router.store.nodes)}</dd>
						<dt>Relationen</dt><dd>{num(router.store.relations)}</dd>
						<dt>Schreibt</dt><dd>{states.length} Stand-Topics · {num(states.reduce((s, t) => s + (t.end ?? 0), 0))}</dd>
					</dl>
					{waits.length > 0 && (
						<Section title='Wartet auf'>
							<dl>
								{waits.map((w) => (
									<Row key={w.projection} label={projectionLabel[w.projection]} className='er-h-text er-h-stalled'>
										{w.rebuilding ? 'baut neu auf' : `${num(w.pending)} offen`}
									</Row>
								))}
							</dl>
						</Section>
					)}
					{reads.length > 0 && (
						<Section title='Liest'>
							<ReadList rows={reads.map((r) => ({ key: r.topic, label: label(r.topic), read: r }))} />
						</Section>
					)}
				</>
			)
			break
		}
		case 'writer':
			title = appName(tg.app, flow)
			health = writerHealth(tg.topics)
			body = (
				<>
					<Section title='Schreibt'>
						<dl>
							{tg.topics.map((t) => (
								<Row key={t.topic} label={shortTopic(t)} className={t.error ? 'er-h-text er-h-none' : ''}>
									{t.error ? refusal(t.error) : `${num(t.end)}${(t.writeRate ?? 0) > 0 ? ` · ${rate(t.writeRate ?? 0)}` : ''}`}
								</Row>
							))}
						</dl>
					</Section>
					<p className='er-muted'>Nach dem Topic-Namen: der Broker lässt ein Modul nur unter seinem Namen schreiben.</p>
					<p>{only(tg.app)}</p>
				</>
			)
			break
		case 'topic': {
			const t = tg.t
			const reads = m.readsOf.get(t.topic) ?? []
			const own = reads.length === 0 ? inboxRead(t) : null
			const w = m.waiting.get(t.topic)
			title = topicLabel(t)
			health = topicHealth(t, m)
			body = (
				<>
					<p className='mono wrap er-muted'>{t.topic}</p>
					<dl>
						<dt>Art</dt><dd>{kindLabel[t.kind]}{t.own && ' des Routers'} · schreibt {appName(t.writer, flow)}</dd>
						{t.deleted && <><dt>Use Case</dt><dd>gelöscht; das Topic bleibt auf dem Broker</dd></>}
						{t.error ? (
							<><dt>Fehler</dt><dd className='er-h-text er-h-none'>{t.error}</dd></>
						) : (
							<>
								<dt>Nachrichten</dt><dd>{num(t.end)}</dd>
								<dt>Schreibrate</dt><dd>{t.writeRate == null ? 'ab der 2. Stichprobe' : rate(t.writeRate)}</dd>
								<dt>Partitionen</dt><dd>{t.partitions}</dd>
								<dt>Cleanup</dt><dd className={t.cleanup ? '' : 'er-muted'}>{t.cleanup ?? `unbekannt (${refusal(t.cleanupError ?? '–')})`}</dd>
							</>
						)}
					</dl>
					{w && (
						<p className='er-h-text er-h-stalled'>
							Der Router wartet auf {projectionLabel[w.projection]}: {w.rebuilding ? 'baut neu auf' : `${num(w.pending)} offen`}.
						</p>
					)}
					{t.inbox && (
						<Section title='Im Router'>
							<dl>
								<dt>Gelesen</dt><dd>{num(t.inbox.read)}</dd>
								<dt>Rückstand</dt><dd className={t.inbox.lag > 0 ? 'er-h-text er-h-behind' : ''}>{num(t.inbox.lag)}{own && t.inbox.lag > 0 && ` · ${estimate(own)}`}</dd>
								<dt>Events/s</dt><dd>{rate(t.inbox.perSecond)}</dd>
								<dt>Zuletzt</dt><dd>{t.inbox.lastAt ? `${clock(t.inbox.lastAt)} (${ago(t.inbox.lastAt, flow.at)})` : 'nie'}</dd>
							</dl>
							<div className='er-outcomes'>
								{outcomes.map((o) => (
									<span key={o} className={`er-o-${o}`}>
										{outcomeLabel[o]} <b>{compact(t.inbox?.outcomes[o] ?? 0)}</b>
									</span>
								))}
							</div>
							<p>
								<button type='button' className='er-link' onClick={() => actions.onModule(t.writer)}>
									Entscheidungen von {t.writer} ansehen
								</button>
							</p>
						</Section>
					)}
					{t.sent && (
						<Section title='Gesendet seit Start'>
							<dl>
								<dt>Gesamt</dt>
								<dd>{num(t.sent.count)}{t.sent.perSecond > 0 && ` · ${rate(t.sent.perSecond)}`} · {ago(t.sent.lastAt, flow.at)}</dd>
								{t.sent.origins.map((f) => (
									<Row key={f.from} label={f.from === router.module ? 'Router selbst' : f.from}>{num(f.count)}{f.perSecond > 0 && ` · ${rate(f.perSecond)}`}</Row>
								))}
							</dl>
						</Section>
					)}
					<Section title='Leser'>
						{reads.length === 0 ? (
							<p className='er-muted'>Keine Gruppe mit Offsets oder Zuweisung.</p>
						) : (
							<ReadList rows={reads.map((x) => ({ key: x.group.group, label: x.group.group, read: x.read }))} />
						)}
					</Section>
					<p>{t.kind === 'state' ? only(t.useCaseName ?? t.useCase ?? t.topic) : t.kind === 'inbox' ? only(t.writer) : only(shortTopic(t))}</p>
				</>
			)
			break
		}
		case 'fold':
			title = `Stand · ${tg.topics.length} Use Cases`
			health = tg.topics.reduce<Health>((h, t) => worse(h, topicHealth(t, m)), 'none')
			body = (
				<>
					<dl>
						{tg.topics.map((t) => (
							<Row key={t.topic} label={t.useCaseName ?? t.useCase ?? t.topic} className={`er-h-text er-h-${topicHealth(t, m)}`}>
								{num(t.end)}{(t.writeRate ?? 0) > 0 && ` · ${rate(t.writeRate ?? 0)}`}
							</Row>
						))}
					</dl>
					<p>
						<button type='button' className='er-link' onClick={actions.onUnfold}>Einzeln zeigen</button>
					</p>
				</>
			)
			break
		case 'reader':
			title = appName(tg.r.app, flow)
			health = readerHealth(tg.r)
			body = (
				<>
					<p>{readerPhrase(tg.r)}</p>
					{tg.r.groups.map((g) => (
						<Section
							key={g.group}
							title={
								<>
									<span className='mono'>{g.group}</span> · {g.state ?? 'unbekannt'}
									{g.members != null && ` · ${g.members} Mitgl.`}
								</>
							}
						>
							{g.error && <p className='er-h-text er-h-none'>{g.error}</p>}
							<ReadList
								rows={g.topics.filter((r) => tg.r.reads.get(r.topic)?.some((x) => x.group === g)).map((r) => ({ key: r.topic, label: label(r.topic), read: r }))}
							/>
						</Section>
					))}
					<p>{only(tg.r.app)}</p>
				</>
			)
			break
		case 'read':
			title = `${appName(tg.app, flow)} liest`
			health = tg.reads.reduce<Health>((h, x) => worse(h, readHealth(x.read)), 'none')
			body = (
				<ReadList
					rows={tg.reads.map((x) => ({
						key: `${x.group.group}|${x.read.topic}`,
						label: tg.topics.length > 1 ? label(x.read.topic) : `${label(x.read.topic)} · ${x.group.group}`,
						read: x.read,
					}))}
				/>
			)
			break
	}
	return (
		<>
			<div className={`er-panel-head er-h-${health}`}>
				<h3>{title}</h3>
				<button type='button' className='er-panel-close' aria-label='Schließen' onClick={actions.onClose}>
					×
				</button>
			</div>
			<div className='er-panel-body'>{body}</div>
		</>
	)
}

function Section({ title, children }: { title: ReactNode; children: ReactNode }) {
	return (
		<section>
			<h4>{title}</h4>
			{children}
		</section>
	)
}

/** One row per read: where, then rate, lag and estimate in the read's health colour. */
function ReadList({ rows }: { rows: { key: string; label: string; read: FlowRead }[] }) {
	return (
		<dl className='er-reads'>
			{rows.map(({ key, label, read }) => (
				<Row key={key} label={label} className={`er-h-text er-h-${readHealth(read)}`}>
					{read.committed != null && <span className='er-muted'>bei {num(read.committed)} · </span>}
					{readText(read)}
				</Row>
			))}
		</dl>
	)
}

function Row({ label, className, children }: { label: string; className?: string; children: ReactNode }) {
	return (
		<>
			<dt title={label}>{label}</dt>
			<dd className={className}>{children}</dd>
		</>
	)
}
