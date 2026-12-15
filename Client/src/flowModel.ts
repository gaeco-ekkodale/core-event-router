// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

// What the flow map derives from GET flow: names, health, who reads what, the filter.

import type { Flow, FlowGroup, FlowRead, FlowTopic, FlowWaiting, Phase, TopicKind } from './api'

export const PREFIX = 'ekkodale.gaeco.'
/** Topic id of the folded state topics. */
export const FOLD = '*'
/** The broker's refusal as the server words it. */
export const NO_RIGHT = 'No right to describe it.'

const integer = new Intl.NumberFormat('de-DE')
const decimal = new Intl.NumberFormat('de-DE', { maximumFractionDigits: 1 })
export const num = (value: number | null | undefined) => (value == null ? '–' : integer.format(value))
/** Short count for nodes and labels: 175.835 → 176 Tsd., 1.234.567 → 1,2 Mio. */
export const compact = (value: number | null | undefined) =>
	value == null ? '–' : value >= 1e6 ? `${decimal.format(value / 1e6)} Mio.` : value >= 1e4 ? `${integer.format(Math.round(value / 1000))} Tsd.` : integer.format(value)
export const rate = (value: number) => `${value >= 10 ? integer.format(Math.round(value)) : decimal.format(value)}/s`
export const clock = (value: string | null) => (value ? new Date(value).toLocaleTimeString('de-DE') : '–')
/** Relative to the server's `at`, so a skewed browser clock does not matter. */
export const ago = (value: string | null, now: string) => {
	if (!value) return 'nie'
	const seconds = Math.max(0, Math.round((Date.parse(now) - Date.parse(value)) / 1000))
	if (seconds < 60) return `vor ${seconds} s`
	if (seconds < 3600) return `vor ${Math.round(seconds / 60)} min`
	return `vor ${decimal.format(seconds / 3600)} h`
}
export const duration = (seconds: number) =>
	seconds < 90 ? `${Math.max(1, Math.round(seconds))} s` : seconds < 5400 ? `${Math.round(seconds / 60)} min` : `${decimal.format(seconds / 3600)} h`

export const phaseClass = (phase: string) =>
	phase === 'Routing'
		? 'er-ok'
		: phase === 'Retrying'
			? 'er-bad'
			: phase === 'WaitingForProjections'
				? 'er-warn'
				: phase === 'Bootstrapping'
					? 'er-info'
					: 'er-muted'
export const phaseLabel: Record<Phase, string> = {
	Starting: 'startet',
	Bootstrapping: 'lädt',
	WaitingForProjections: 'wartet',
	Routing: 'läuft',
	Retrying: 'Fehler, wiederholt',
}
export const projectionLabel: Record<FlowWaiting['projection'], string> = { usecase: 'Use Cases', guideline: 'Guidelines', access: 'Rechte' }
export const kindLabel: Record<TopicKind, string> = { package: 'Paket', inbox: 'Eingang', state: 'Stand', other: 'Topic' }

/** In short, as the map shows it. */
export const refusal = (error: string) => (error.includes(NO_RIGHT) ? 'keine Rechte' : error)
export const appName = (app: string, flow: Flow) => (app === flow.router.module ? 'Event Router' : app)

/** Without `ekkodale.gaeco.`, the writer (drawn next to it) and `public.`. */
export function shortTopic(t: FlowTopic): string {
	let name = t.topic.startsWith(PREFIX) ? t.topic.slice(PREFIX.length) : t.topic
	if (name.startsWith(`${t.writer}.`)) name = name.slice(t.writer.length + 1)
	return name.startsWith('public.') ? name.slice('public.'.length) : name
}
/** The name on the node; the column says what kind it is. */
export const nodeTitle = (t: FlowTopic) => (t.kind === 'state' ? (t.useCaseName ?? t.useCase ?? t.topic) : t.kind === 'inbox' ? t.writer : shortTopic(t))
/** The name in lists, where the column is missing. */
export const topicLabel = (t: FlowTopic) =>
	t.kind === 'state' ? `Stand ${nodeTitle(t)}` : t.kind === 'inbox' ? `Eingang ${t.writer}` : `${t.writer} · ${shortTopic(t)}`

/**
 * How data flows at a node or edge, worst wins: `ok` up to date, `behind` catching up, `stalled` not
 * catching up or not moving (also: the router waits), `error`, `none` no right or nothing measurable.
 */
export type Health = 'none' | 'ok' | 'behind' | 'stalled' | 'error'
const rank: Record<Health, number> = { none: 0, ok: 1, behind: 2, stalled: 3, error: 4 }
export const worse = (a: Health, b: Health): Health => (rank[a] >= rank[b] ? a : b)
export const healthLabel: Record<Health, string> = {
	ok: 'aktuell',
	behind: 'holt auf',
	stalled: 'holt nicht auf, steht',
	error: 'Fehler',
	none: 'keine Rechte, nicht messbar',
}
export const errorHealth = (error: string): Health => (error.includes(NO_RIGHT) ? 'none' : 'error')
export const phaseHealth = (phase: Phase): Health =>
	phase === 'Routing' ? 'ok' : phase === 'Retrying' ? 'error' : phase === 'WaitingForProjections' ? 'stalled' : 'behind'

export function readHealth(r: FlowRead): Health {
	if (r.committed == null || r.lag == null) return 'none'
	if (r.lag === 0) return 'ok'
	// Without a rate yet (first sample) it counts as catching up.
	return r.catchUpSeconds != null || r.readRate == null ? 'behind' : 'stalled'
}
/** When a read has caught up, e.g. "~2 min", "holt nicht auf" or "steht". */
export const estimate = (r: FlowRead) =>
	r.catchUpSeconds != null ? `~${duration(r.catchUpSeconds)}` : r.readRate == null ? 'Rate ab der 2. Stichprobe' : r.readRate > 0 ? 'holt nicht auf' : 'steht'
/** How a group reads a topic in full, e.g. "1.480/s · 175.835 zurück · ~2 min". */
export function readText(r: FlowRead): string {
	if (r.committed == null) return 'bestätigt keine Offsets, nicht messbar'
	const parts = [r.readRate == null ? 'Rate ab der 2. Stichprobe' : rate(r.readRate)]
	if (r.lag == null) parts.push('Rückstand unbekannt')
	else if (r.lag === 0) parts.push('aktuell')
	else {
		parts.push(`${num(r.lag)} zurück`)
		if (r.readRate != null) parts.push(estimate(r))
	}
	return parts.join(' · ')
}
/** The read that matters most: the one furthest behind. */
export const worst = (reads: FlowRead[]) => [...reads].sort((a, b) => (b.lag ?? -1) - (a.lag ?? -1))[0]
/** What the router made of an inbox, as a read, for when the broker shows no group of it. */
export const inboxRead = (t: FlowTopic): FlowRead | null =>
	t.inbox && {
		topic: t.topic,
		committed: t.inbox.read,
		lag: t.inbox.lag,
		readRate: t.inbox.perSecond,
		catchUpSeconds: t.inbox.lag === 0 ? 0 : t.inbox.perSecond > 0 ? t.inbox.lag / t.inbox.perSecond : null,
	}

/** Together: how far behind and when the slowest has caught up (null: one does not catch up). */
export function behindOf(reads: FlowRead[]) {
	const behind = reads.filter((x) => x.committed != null && (x.lag ?? 0) > 0)
	const lag = behind.reduce((s, x) => s + (x.lag ?? 0), 0)
	const slowest = behind.some((x) => x.catchUpSeconds == null) ? null : Math.max(0, ...behind.map((x) => x.catchUpSeconds ?? 0))
	return { lag, slowest }
}

export type Band = 'p' | 'm'
export interface Read { group: FlowGroup; read: FlowRead }
/** The groups of one app in one band, with what they read per topic. */
export interface ReaderApp {
	app: string
	own: boolean
	groups: FlowGroup[]
	reads: Map<string, Read[]>
}
export interface Model {
	flow: Flow
	/** Apps reading packages and other topics. */
	p: ReaderApp[]
	/** Apps reading state topics (and inboxes, besides the router). */
	m: ReaderApp[]
	/** The router's reads of inboxes, packages and other topics: edges into its node. */
	into: Map<string, Read[]>
	/** Every read per topic, by any group. */
	readsOf: Map<string, Read[]>
	/** The topics the router waits on, with what it waits for. */
	waiting: Map<string, FlowWaiting>
}

export const bandOf = (kind: TopicKind): Band => (kind === 'package' || kind === 'other' ? 'p' : 'm')
const push = <K, V>(map: Map<K, V[]>, key: K, value: V) => map.set(key, [...(map.get(key) ?? []), value])

export function model(flow: Flow): Model {
	const router = flow.router.module
	const kindOf = new Map(flow.topics.map((t) => [t.topic, t.kind]))
	const bands = { p: new Map<string, ReaderApp>(), m: new Map<string, ReaderApp>() }
	const into = new Map<string, Read[]>()
	const readsOf = new Map<string, Read[]>()
	const appIn = (band: Band, g: FlowGroup) => {
		const r: ReaderApp = bands[band].get(g.app) ?? { app: g.app, own: false, groups: [], reads: new Map() }
		r.own ||= g.own
		if (!r.groups.includes(g)) r.groups.push(g)
		bands[band].set(g.app, r)
		return r
	}
	const rest: FlowGroup[] = []
	flow.groups.forEach((g) => {
		let placed = false
		g.topics.forEach((read) => {
			push(readsOf, read.topic, { group: g, read })
			const kind = kindOf.get(read.topic)
			if (!kind) return
			placed = true
			if (g.app === router && kind !== 'state') push(into, read.topic, { group: g, read })
			else push(appIn(bandOf(kind), g).reads, read.topic, { group: g, read })
		})
		if (!placed) rest.push(g)
	})
	// Groups without a known topic, e.g. not describable: with their app, else in the main band.
	rest.forEach((g) => appIn(!bands.m.has(g.app) && bands.p.has(g.app) ? 'p' : 'm', g))

	// The topics of the router's waiting groups; without the group, the projection's own packages.
	const waiting = new Map<string, FlowWaiting>()
	flow.router.waiting?.forEach((w) => {
		const group = flow.groups.find((g) => g.group === w.group)
		const topics = group?.topics.length ? group.topics.map((r) => r.topic) : flow.topics.filter((t) => t.kind === 'package' && t.writer === w.projection).map((t) => t.topic)
		topics.forEach((t) => waiting.set(t, w))
	})
	return { flow, p: [...bands.p.values()], m: [...bands.m.values()], into, readsOf, waiting }
}

export function topicHealth(t: FlowTopic, m: Model): Health {
	if (t.error) return errorHealth(t.error)
	let h: Health = m.waiting.has(t.topic) ? 'stalled' : 'ok'
	const reads = m.readsOf.get(t.topic) ?? []
	reads.forEach((x) => (h = worse(h, readHealth(x.read))))
	const own = inboxRead(t)
	if (own && !reads.some((x) => x.group.app === m.flow.router.module)) h = worse(h, readHealth(own))
	return h
}
export function readerHealth(r: ReaderApp): Health {
	let h: Health = 'none'
	r.groups.forEach((g) => g.error && (h = worse(h, errorHealth(g.error))))
	r.reads.forEach((list) => list.forEach((x) => (h = worse(h, readHealth(x.read)))))
	return h
}
export const writerHealth = (topics: FlowTopic[]): Health =>
	topics.reduce<Health>((h, t) => worse(h, t.error ? errorHealth(t.error) : 'ok'), 'none')

/** Without the state topics of deleted use cases, and without the reads of them. */
export function withoutDeleted(flow: Flow): Flow {
	const hidden = new Set(flow.topics.filter((t) => t.deleted).map((t) => t.topic))
	if (hidden.size === 0) return flow
	const groups = flow.groups
		// A group that read only such topics goes; one that showed none, e.g. not describable, stays.
		.filter((g) => g.topics.length === 0 || g.topics.some((r) => !hidden.has(r.topic)))
		.map((g) => ({ ...g, topics: g.topics.filter((r) => !hidden.has(r.topic)) }))
	return { ...flow, topics: flow.topics.filter((t) => !hidden.has(t.topic)), groups }
}

/** Modules and use cases to pick in the filter. */
export function filterOptions(flow: Flow): string[] {
	const apps = new Set([...flow.topics.map((t) => t.writer), ...flow.groups.map((g) => g.app)])
	apps.delete(flow.router.module)
	const useCases = flow.topics.filter((t) => t.kind === 'state').map(nodeTitle)
	return [...[...apps].sort(), ...useCases.sort()]
}

/**
 * Only what is connected to a module, use case or topic matching `query`. A module: the topics it
 * writes with all their readers, the topics it reads with its own reads, and the state topics it fed.
 * A use case: its state topic with its readers and the inboxes of the modules that fed it. Null when
 * nothing matches.
 */
export function filterFlow(flow: Flow, query: string): Flow | null {
	const q = query.trim().toLowerCase()
	if (!q) return flow
	const apps = new Set([...flow.topics.map((t) => t.writer), ...flow.groups.map((g) => g.app)])
	const exact = [...apps].filter((a) => a.toLowerCase() === q)
	const matchedApps = new Set(exact.length > 0 ? exact : [...apps].filter((a) => a.toLowerCase().includes(q)))
	const states = flow.topics.filter((t) => t.kind === 'state')
	const matchedStates = states.filter((t) => nodeTitle(t).toLowerCase().includes(q) || (t.useCase ?? '').toLowerCase() === q)
	const matchedTopics = flow.topics.filter((t) => t.kind !== 'state' && t.kind !== 'inbox' && t.topic.toLowerCase().includes(q))
	if (matchedApps.size + matchedStates.length + matchedTopics.length === 0) return null

	const shown = new Set<string>()
	/** Topics whose every reader stays. */
	const allReads = new Set<string>()
	/** Topics of which only these apps' reads stay. */
	const ownReads = new Map<string, Set<string>>()
	const whole = (topic: string) => {
		shown.add(topic)
		allReads.add(topic)
	}
	const inboxOf = (app: string) => flow.topics.find((t) => t.kind === 'inbox' && t.writer === app)
	matchedApps.forEach((app) => {
		flow.topics.filter((t) => t.writer === app).forEach((t) => whole(t.topic))
		flow.groups
			.filter((g) => g.app === app)
			.forEach((g) =>
				g.topics.forEach((r) => {
					shown.add(r.topic)
					ownReads.set(app, (ownReads.get(app) ?? new Set()).add(r.topic))
				}),
			)
		states.filter((t) => t.sent?.origins.some((o) => o.from === app)).forEach((t) => whole(t.topic))
	})
	matchedStates.forEach((t) => {
		whole(t.topic)
		t.sent?.origins.forEach((o) => {
			const inbox = inboxOf(o.from)
			if (inbox) whole(inbox.topic)
		})
	})
	matchedTopics.forEach((t) => whole(t.topic))

	const groups = flow.groups
		.map((g) => ({ ...g, topics: g.topics.filter((r) => shown.has(r.topic) && (allReads.has(r.topic) || !!ownReads.get(g.app)?.has(r.topic))) }))
		.filter((g) => g.topics.length > 0 || matchedApps.has(g.app))
	return { ...flow, topics: flow.topics.filter((t) => shown.has(t.topic)), groups }
}
