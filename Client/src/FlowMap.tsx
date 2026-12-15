// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

import { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import type { HTMLAttributes, KeyboardEvent, MouseEvent, ReactNode } from 'react'
import { api } from './api'
import type { Flow, FlowRead, FlowTopic } from './api'
import { Brief, Details, target } from './FlowPanel'
import {
	FOLD,
	PREFIX,
	ago,
	behindOf,
	bandOf,
	clock,
	compact,
	duration,
	estimate,
	filterFlow,
	filterOptions,
	healthLabel,
	inboxRead,
	model,
	nodeTitle,
	num,
	phaseClass,
	phaseHealth,
	phaseLabel,
	projectionLabel,
	rate,
	readHealth,
	readerHealth,
	refusal,
	topicHealth,
	withoutDeleted,
	worse,
	worst,
	writerHealth,
} from './flowModel'
import type { Band, Health, Model, ReaderApp } from './flowModel'

// Geometry in px. Two bands. Above: packages and other topics, who writes → topic → who reads; the
// router's reads of them run down into the router. Below, the main flow: inboxes → router → state
// topics per use case → who reads them. Columns have fixed widths; the gaps between them share the
// width of the plugin area, down to MIN_WIDTH, below which the map scrolls.
const PAD = 12
const HEAD = 26
const ROW = 40
const ROW_GAP = 8
const HINT = 56
const BAND_GAP = 32
const ROUTER_H = 92
const MIN_WIDTH = 1040
/** More state topics than this start folded into one node. */
const FOLD_AT = 6

/** Whether the viewer shows the state topics of deleted use cases, kept per browser. A convenience only. */
const SHOW_DELETED_KEY = 'gaeco.eventrouter.flowMap.showDeleted'
const readShowDeleted = () => {
	try {
		return localStorage.getItem(SHOW_DELETED_KEY) === '1'
	} catch {
		return false
	}
}
const storeShowDeleted = (show: boolean) => {
	try {
		localStorage.setItem(SHOW_DELETED_KEY, show ? '1' : '0')
	} catch {
		// Without storage the choice holds until the page is reloaded.
	}
}

interface Col { x: number; w: number }
function columns(width: number) {
	const w = { writer: 120, pkg: 180, inbox: 160, router: 190, state: 176, reader: 160 }
	const free = width - 2 * PAD - w.inbox - w.router - w.state - w.reader
	const inbox = { x: PAD, w: w.inbox }
	const router = { x: inbox.x + inbox.w + Math.round(free * 0.3), w: w.router }
	const state = { x: router.x + router.w + Math.round(free * 0.24), w: w.state }
	const writer = { x: PAD, w: w.writer }
	// The packages end left of the router's top ports, so its reads of them bend down into it.
	const pkg = { x: Math.min(writer.x + writer.w + 36, router.x + 80 - w.pkg), w: w.pkg }
	return { writer, pkg, inbox, router, state, reader: { x: width - PAD - w.reader, w: w.reader } } satisfies Record<string, Col>
}

interface Box { x: number; y: number; w: number; h: number }
interface Edge {
	key: string
	from: string
	to: string
	d: string
	width: number
	/** Data moves right now: write or read rate above 0. */
	live: boolean
	own: boolean
	unmeasured: boolean
	/** Behind or stalled reads colour their edge; the router's waits too. */
	health?: Health
	waiting?: boolean
	/** Only at reads that are behind: their rate. */
	label?: { x: number; y: number; text: string; anchor: 'start' | 'middle' | 'end' }
}
interface Layout {
	width: number
	height: number
	heads: { x: number; y: number; text: string }[]
	/** Line between the bands. */
	separator: number | null
	/** Where the fold toggle of the state topics goes. */
	toggle: { x: number; y: number } | null
	writers: { app: string; topics: FlowTopic[]; box: Box }[]
	topics: { t: FlowTopic; box: Box }[]
	folded: { topics: FlowTopic[]; box: Box } | null
	router: Box
	readers: { band: Band; r: ReaderApp; box: Box }[]
	hints: { box: Box; title: string; text: string }[]
	empty: { box: Box; text: string }[]
	edges: Edge[]
	boxes: Map<string, Box>
}

const stack = (count: number, height = ROW) => (count === 0 ? 0 : count * height + (count - 1) * ROW_GAP)
/** `n` port positions around `center`, `step` apart but at most `max` in total. */
const ports = (n: number, center: number, max: number, step: number) => {
	if (n <= 1) return [center]
	const span = Math.min(max, (n - 1) * step)
	return Array.from({ length: n }, (_, i) => center - span / 2 + (i * span) / (n - 1))
}
const curve = (x1: number, y1: number, x2: number, y2: number) => {
	const c = (x2 - x1) / 2
	return `M${x1},${y1} C${x1 + c},${y1} ${x2 - c},${y2} ${x2},${y2}`
}
/** Right, then down at `x2` into the top of a box below. */
const elbow = (x1: number, y1: number, x2: number, y2: number) => {
	const r = Math.min(20, x2 - x1, (y2 - y1) / 2)
	return `M${x1},${y1} H${x2 - r} Q${x2},${y1} ${x2},${y1 + r} V${y2}`
}
/** Square root, so small flows stay visible next to big ones. */
const thickness = (value: number, max: number) => (value <= 0 || max <= 0 ? 1.5 : 1.5 + 2.5 * Math.sqrt(value / max))
const mid = (box: Box) => box.y + box.h / 2
const bottom = (box: Box | null | undefined) => (box ? box.y + box.h : 0)
const sum = (topics: FlowTopic[], value: (t: FlowTopic) => number | null) => topics.reduce((s, t) => s + (value(t) ?? 0), 0)
const topicKey = (topic: string) => `t:${topic}`

function layout(m: Model, fold: boolean, width: number, filtering: boolean): Layout {
	const { flow } = m
	const COL = columns(width)
	const byName = (a: FlowTopic, b: FlowTopic) => nodeTitle(a).localeCompare(nodeTitle(b))
	const packages = flow.topics.filter((t) => bandOf(t.kind) === 'p')
	const inboxes = flow.topics.filter((t) => t.kind === 'inbox').sort(byName)
	const states = flow.topics.filter((t) => t.kind === 'state').sort(byName)
	const folding = fold && states.length > 1
	const kindOf = new Map(flow.topics.map((t) => [t.topic, t.kind]))
	/** The node a topic is drawn as. */
	const nodeOf = (topic: string) => (folding && kindOf.get(topic) === 'state' ? topicKey(FOLD) : topicKey(topic))

	const heads: Layout['heads'] = []
	const edges: Edge[] = []
	const topics: Layout['topics'] = []
	const writers: Layout['writers'] = []
	const placedReaders: Layout['readers'] = []
	const hints: Layout['hints'] = []
	const empty: Layout['empty'] = []
	const boxes = new Map<string, Box>()
	const place = (t: FlowTopic, box: Box) => {
		topics.push({ t, box })
		boxes.set(topicKey(t.topic), box)
	}
	const maxEnd = (list: FlowTopic[]) => Math.max(0, ...list.map((t) => t.end ?? 0))

	const writeEdge = (from: string, to: string, list: FlowTopic[], own: boolean, max: number, d: string): Edge => ({
		key: `${from}>${to}`,
		from,
		to,
		d,
		width: thickness(sum(list, (t) => t.end), max),
		live: sum(list, (t) => t.writeRate) > 0,
		own,
		unmeasured: false,
	})
	const readEdge = (from: string, to: string, reads: FlowRead[], own: boolean, d: string, at: { x: number; y: number; anchor: 'start' | 'middle' | 'end' }): Edge => {
		const w = worst(reads)
		const health = reads.reduce<Health>((h, r) => worse(h, readHealth(r)), 'none')
		const behind = health === 'behind' || health === 'stalled'
		return {
			key: `${from}>${to}`,
			from,
			to,
			d,
			width: 1.5,
			live: reads.some((r) => (r.readRate ?? 0) > 0),
			own,
			unmeasured: reads.every((r) => r.committed == null),
			health: behind ? health : undefined,
			label: behind && w.readRate != null ? { ...at, text: rate(w.readRate) } : undefined,
		}
	}
	/** Readers next to the nodes they read (mean y), pushed down where they would overlap, with their edges. */
	const placeReaders = (band: Band, apps: ReaderApp[], start: number) => {
		let next = start
		apps
			.map((r) => {
				const from = new Map<string, FlowRead[]>()
				r.reads.forEach((reads, topic) => {
					const node = nodeOf(topic)
					if (boxes.has(node)) from.set(node, [...(from.get(node) ?? []), ...reads.map((x) => x.read)])
				})
				const ys = [...from.keys()].map((k) => mid(boxes.get(k)!))
				return { r, from, at: ys.length ? ys.reduce((a, b) => a + b, 0) / ys.length : Number.POSITIVE_INFINITY }
			})
			.sort((a, b) => a.at - b.at || a.r.app.localeCompare(b.r.app))
			.forEach(({ r, from, at }) => {
				const y = Math.max(next, Number.isFinite(at) ? at - ROW / 2 : next)
				next = y + ROW + ROW_GAP
				const box = { x: COL.reader.x, y, w: COL.reader.w, h: ROW }
				const key = `r:${band}:${r.app}`
				placedReaders.push({ band, r, box })
				boxes.set(key, box)
				const list = [...from.entries()].map(([node, reads]) => ({ node, reads, b: boxes.get(node)! })).sort((a, b) => a.b.y - b.b.y)
				const at2 = ports(list.length, mid(box), ROW - 12, 6)
				list.forEach(({ node, reads, b }, i) => {
					const x1 = b.x + b.w
					const y1 = mid(b)
					// A single edge is labelled at the reader, where it has its row to itself; several in the middle, where they fan out.
					const at =
						list.length === 1
							? { x: box.x - 8, y: at2[i] - 6, anchor: 'end' as const }
							: { x: (x1 + box.x) / 2, y: (y1 + at2[i]) / 2 - 5, anchor: 'middle' as const }
					edges.push(readEdge(node, key, reads, r.own, curve(x1, y1, box.x, at2[i]), at))
				})
			})
		return next - ROW_GAP
	}

	// Band of packages and other topics.
	let top = 0
	let separator: number | null = null
	const intoRouter: { t: FlowTopic; box: Box }[] = []
	if (packages.length > 0) {
		const content = top + HEAD
		const read = (t: FlowTopic) => (m.into.has(t.topic) ? 1 : 0)
		const rank = new Map<string, number>()
		packages.forEach((t) => rank.set(t.writer, Math.max(rank.get(t.writer) ?? 0, read(t))))
		// Grouped by writer; what the router reads at the bottom, next to it, so those edges cross little.
		packages.sort((a, b) => rank.get(a.writer)! - rank.get(b.writer)! || a.writer.localeCompare(b.writer) || read(a) - read(b) || byName(a, b))
		packages.forEach((t, i) => {
			const box = { x: COL.pkg.x, y: content + i * (ROW + ROW_GAP), w: COL.pkg.w, h: ROW }
			place(t, box)
			if (read(t)) intoRouter.push({ t, box })
			const last = writers[writers.length - 1]
			if (last && last.app === t.writer) {
				last.topics.push(t)
				last.box.h = box.y + box.h - last.box.y
			} else writers.push({ app: t.writer, topics: [t], box: { x: COL.writer.x, y: box.y, w: COL.writer.w, h: ROW } })
		})
		writers.forEach((w) => {
			const key = `w:${w.app}`
			boxes.set(key, w.box)
			w.topics.forEach((t) => {
				const b = boxes.get(topicKey(t.topic))!
				edges.push(writeEdge(key, topicKey(t.topic), [t], t.own, 0, curve(w.box.x + w.box.w, mid(b), b.x, mid(b))))
			})
		})
		const readersBottom = placeReaders('p', m.p, content)
		heads.push({ x: COL.writer.x, y: top + 17, text: 'Schreibt' }, { x: COL.pkg.x, y: top + 17, text: 'Pakete' }, { x: COL.reader.x, y: top + 17, text: 'Liest' })
		const bandBottom = Math.max(...topics.map((p) => bottom(p.box)), readersBottom)
		separator = bandBottom + BAND_GAP / 2
		top = bandBottom + BAND_GAP
	}

	// Main band: inboxes → router → state topics → readers, each column centred on the tallest.
	const content = top + HEAD
	const topicsHint = flow.topicsError ? { x: COL.inbox.x, y: content, w: COL.inbox.w, h: HINT } : null
	const groupsHint = flow.groupsError ? { x: COL.reader.x, y: content, w: COL.reader.w, h: HINT } : null
	if (topicsHint) hints.push({ box: topicsHint, title: 'Topics nicht lesbar', text: flow.topicsError ?? '' })
	if (groupsHint) hints.push({ box: groupsHint, title: 'Leser nicht lesbar', text: flow.groupsError ?? '' })
	const flowTop = content + (topicsHint ? HINT + ROW_GAP : 0)
	const stateRows = folding ? 1 : Math.max(states.length, 1)
	const contentH = Math.max(stack(Math.max(inboxes.length, 1)), stack(stateRows), ROUTER_H)
	const centered = (h: number) => flowTop + (contentH - h) / 2
	const router: Box = { x: COL.router.x, y: centered(ROUTER_H), w: COL.router.w, h: ROUTER_H }
	const routerMid = mid(router)
	boxes.set('router', router)

	const inTop = centered(stack(inboxes.length))
	inboxes.forEach((t, i) => place(t, { x: COL.inbox.x, y: inTop + i * (ROW + ROW_GAP), w: COL.inbox.w, h: ROW }))
	if (inboxes.length === 0 && !topicsHint && !filtering)
		empty.push({ box: { x: COL.inbox.x, y: centered(ROW), w: COL.inbox.w, h: ROW }, text: flow.topics.length === 0 ? `Keine Topics unter ${PREFIX}` : 'Kein Eingang.' })
	const inPorts = ports(inboxes.length, routerMid, ROUTER_H - 24, 12)
	inboxes.forEach((t, i) => {
		const b = boxes.get(topicKey(t.topic))!
		const group = m.into.get(t.topic)?.map((x) => x.read)
		const own = inboxRead(t)
		const reads = group ?? (own ? [own] : [])
		const from = topicKey(t.topic)
		const x1 = b.x + b.w
		const y1 = mid(b)
		const d = curve(x1, y1, router.x, inPorts[i])
		if (reads.length > 0) edges.push(readEdge(from, 'router', reads, true, d, { x: x1 + 6, y: inPorts[i] < y1 - 4 ? y1 + 14 : y1 - 6, anchor: 'start' }))
		else edges.push({ key: `${from}>router`, from, to: 'router', d, width: 1.5, live: false, own: true, unmeasured: false })
	})

	let folded: Layout['folded'] = null
	if (folding) {
		folded = { topics: states, box: { x: COL.state.x, y: centered(ROW), w: COL.state.w, h: ROW } }
		boxes.set(topicKey(FOLD), folded.box)
		edges.push(writeEdge('router', topicKey(FOLD), states, true, sum(states, (t) => t.end), curve(router.x + router.w, routerMid, COL.state.x, mid(folded.box))))
	} else {
		const stateTop = centered(stack(states.length))
		const max = maxEnd(states)
		const outPorts = ports(states.length, routerMid, ROUTER_H - 24, 10)
		states.forEach((t, i) => {
			const box = { x: COL.state.x, y: stateTop + i * (ROW + ROW_GAP), w: COL.state.w, h: ROW }
			place(t, box)
			edges.push(writeEdge('router', topicKey(t.topic), [t], true, max, curve(router.x + router.w, outPorts[i], box.x, mid(box))))
		})
		if (states.length === 0 && flow.topics.length > 0 && !filtering)
			empty.push({ box: { x: COL.state.x, y: centered(ROW), w: COL.state.w, h: ROW }, text: 'Noch kein Stand-Topic.' })
	}

	// The router's reads of packages: into its top, the upper topic further right, so the edges do not cross.
	const topPorts = ports(intoRouter.length, router.x + router.w - 16 - (router.w - 116) / 2, router.w - 116, 18).reverse()
	intoRouter.forEach(({ t, box }, i) => {
		const reads = m.into.get(t.topic)!.map((x) => x.read)
		const x1 = box.x + box.w
		const y1 = mid(box)
		const edge = readEdge(topicKey(t.topic), 'router', reads, true, elbow(x1, y1, topPorts[i], router.y), { x: x1 + 8, y: y1 - 6, anchor: 'start' })
		edges.push(m.waiting.has(t.topic) ? { ...edge, waiting: true, health: 'stalled', label: undefined } : edge)
	})

	const readersBottom = placeReaders('m', m.m, content + (groupsHint ? HINT + ROW_GAP : 0))
	if (flow.groups.length === 0 && !groupsHint && !filtering)
		empty.push({ box: { x: COL.reader.x, y: centered(ROW), w: COL.reader.w, h: ROW }, text: 'Keine Leser gefunden.' })

	heads.push(
		{ x: COL.inbox.x, y: top + 17, text: 'Eingänge' },
		{ x: COL.state.x, y: top + 17, text: 'Stand pro Use Case' },
		{ x: COL.reader.x, y: top + 17, text: 'Liest' },
	)

	return {
		width,
		height: Math.max(flowTop + contentH, readersBottom, bottom(topicsHint), bottom(groupsHint), ...empty.map((e) => bottom(e.box))) + PAD,
		heads,
		separator,
		toggle: states.length > 3 ? { x: COL.state.x + 134, y: top + 17 } : null,
		writers,
		topics,
		folded,
		router,
		readers: placedReaders,
		hints,
		empty,
		edges,
		boxes,
	}
}

/** The keys of every node that stands for `app`: as writer, as reader in either band, by its inbox, as the router. */
function appNodes(app: string, flow: Flow): string[] {
	const keys = [`w:${app}`, `r:p:${app}`, `r:m:${app}`]
	const inbox = flow.topics.find((t) => t.kind === 'inbox' && t.writer === app)
	if (inbox) keys.push(topicKey(inbox.topic))
	if (app === flow.router.module) keys.push('router')
	return keys
}
const appOf = (key: string, flow: Flow) =>
	key === 'router' ? flow.router.module : key.startsWith('w:') ? key.slice(2) : key.startsWith('r:') ? key.slice(4) : null

/**
 * What belongs to the focused element; everything else is dimmed. From a node the flow is followed
 * both ways through topics up to the next app, so a writer shows who reads its topics.
 */
function related(key: string, edges: Edge[], flow: Flow): Set<string> {
	const set = new Set<string>([key])
	const isTopic = (node: string) => node.startsWith('t:')
	const follow = (node: string, forward: boolean) =>
		edges.forEach((e) => {
			if ((forward ? e.from : e.to) !== node || set.has(e.key)) return
			const next = forward ? e.to : e.from
			set.add(e.key).add(next)
			if (isTopic(next)) follow(next, forward)
		})
	const edge = edges.find((e) => e.key === key)
	if (edge) {
		set.add(edge.from).add(edge.to)
		if (isTopic(edge.from)) follow(edge.from, false)
		if (isTopic(edge.to)) follow(edge.to, true)
		return set
	}
	follow(key, true)
	follow(key, false)
	const app = appOf(key, flow)
	if (app) appNodes(app, flow).forEach((k) => set.add(k))
	return set
}

interface Tip { key: string; x: number; y: number }
interface Selection { key: string; side: 'left' | 'right' }
const healthOrder: Health[] = ['ok', 'behind', 'stalled', 'error', 'none']

/**
 * Live map of every gaeco topic around the router: packages above; below, inboxes → router → state
 * topics → who reads them. Each node is coloured by how its data flows; edges move while data moves.
 * Hover shows a few lines, a click the details in a panel at the side. Polled every 2 s.
 */
export default function FlowMap({ token, onModule }: { token: string | undefined; onModule: (module: string) => void }) {
	const [flow, setFlow] = useState<Flow>()
	const [error, setError] = useState<string>()
	const [tip, setTip] = useState<Tip>()
	const [sel, setSel] = useState<Selection>()
	const [query, setQuery] = useState('')
	/** Whether the state topics are shown one by one; undefined: by their number. */
	const [open, setOpen] = useState<boolean>()
	const [showDeleted, setShowDeleted] = useState(readShowDeleted)
	const [width, setWidth] = useState(1280)
	const wrap = useRef<HTMLDivElement>(null)

	useEffect(() => {
		let cancelled = false
		let busy = false
		const load = async () => {
			if (busy) return
			busy = true
			try {
				const next = await api<Flow>(token, 'flow')
				if (cancelled) return
				setFlow(next)
				setError(undefined)
			} catch (e) {
				if (!cancelled) setError((e as Error).message)
			} finally {
				busy = false
			}
		}
		load()
		const timer = setInterval(load, 2000)
		return () => {
			cancelled = true
			clearInterval(timer)
		}
	}, [token])

	// The map takes the width of the plugin area.
	const measured = !!flow
	useLayoutEffect(() => {
		const el = wrap.current
		if (!el) return
		const update = () => setWidth(el.clientWidth)
		update()
		const observer = new ResizeObserver(update)
		observer.observe(el)
		return () => observer.disconnect()
	}, [measured])

	useEffect(() => {
		if (!sel) return
		const close = (e: globalThis.KeyboardEvent) => e.key === 'Escape' && setSel(undefined)
		window.addEventListener('keydown', close)
		return () => window.removeEventListener('keydown', close)
	}, [sel])

	const deletedCount = flow?.topics.filter((t) => t.deleted).length ?? 0
	const visible = useMemo(() => (flow && !showDeleted ? withoutDeleted(flow) : flow), [flow, showDeleted])
	const filtered = useMemo(() => (visible ? filterFlow(visible, query) : undefined), [visible, query])
	const shown = filtered ?? visible
	const m = useMemo(() => (shown ? model(shown) : undefined), [shown])
	const stateCount = shown?.topics.filter((t) => t.kind === 'state').length ?? 0
	const fold = !(open ?? stateCount <= FOLD_AT)
	const map = useMemo(() => (m ? layout(m, fold, Math.max(MIN_WIDTH, width), !!query.trim()) : undefined), [m, fold, width, query])
	const options = useMemo(() => (visible ? filterOptions(visible) : []), [visible])

	if (!flow || !m || !map) return <p className={error ? 'er-bad' : 'er-muted'}>{error ?? 'Lade Karte …'}</p>

	const focusKey = tip?.key ?? sel?.key
	const focus = focusKey ? related(focusKey, map.edges, m.flow) : null
	const dim = (key: string) => (focus && !focus.has(key) ? ' er-dim' : '')
	const folded = map.folded?.topics ?? []
	const hover = (key: string) => ({
		onMouseMove: (e: MouseEvent) => {
			const rect = wrap.current?.getBoundingClientRect()
			if (rect) setTip({ key, x: e.clientX - rect.left, y: e.clientY - rect.top })
		},
		onMouseLeave: () => setTip(undefined),
	})
	/** Opens the panel on the side away from the element, so it covers neither it nor the router. */
	const select = (key: string) => {
		if (sel?.key === key) return setSel(undefined)
		const box = map.boxes.get(key.includes('>') ? key.slice(key.indexOf('>') + 1) : key)
		const center = box ? box.x + box.w / 2 : 0
		setSel({ key, side: center > map.width * 0.62 ? 'left' : 'right' })
		setTip(undefined)
	}
	const pick = (key: string) => ({
		...hover(key),
		onClick: (e: MouseEvent) => {
			e.stopPropagation()
			select(key)
		},
		onKeyDown: (e: KeyboardEvent) => {
			if (e.key === 'Enter' || e.key === ' ') {
				e.preventDefault()
				select(key)
			}
		},
		role: 'button',
		tabIndex: 0,
	})
	const node = (key: string, health: Health, extra = '') => `er-h-${health}${extra}${sel?.key === key ? ' er-sel' : ''}${dim(key)}`
	const { router, sampling } = m.flow
	const tipTarget = tip && target(tip.key, m, folded)
	const selTarget = sel && target(sel.key, m, folded)
	const waits = router.waiting ?? []

	return (
		<div className='er-map'>
			<div className='er-map-bar'>
				<input
					type='search'
					className='er-map-filter'
					list='er-map-filter'
					placeholder='Modul oder Use Case filtern'
					value={query}
					onChange={(e) => {
						setQuery(e.target.value)
						setSel(undefined)
					}}
				/>
				<datalist id='er-map-filter'>
					{options.map((o) => (
						<option key={o} value={o} />
					))}
				</datalist>
				{query && !filtered && <span className='er-muted'>Nichts gefunden</span>}
				{deletedCount > 0 && (
					<label className='er-map-check'>
						<input
							type='checkbox'
							checked={showDeleted}
							onChange={(e) => {
								setShowDeleted(e.target.checked)
								storeShowDeleted(e.target.checked)
								setSel(undefined)
							}}
						/>
						Gelöschte zeigen ({deletedCount})
					</label>
				)}
				<span className='er-map-legend'>
					{healthOrder.map((h) => (
						<span key={h} className={`er-map-key er-h-${h}`}><i />{healthLabel[h]}</span>
					))}
					<span className='er-map-key er-map-key-flow'><i />fließt</span>
				</span>
				<span className='er-muted er-map-at'>
					{clock(flow.at)}
					{sampling.samples >= 2 && ` · Raten über ${num(Math.round(sampling.seconds))} s`}
				</span>
				{error && <span className='er-bad'>{error}</span>}
			</div>
			<div className='er-map-wrap' ref={wrap}>
				<div className='er-map-scroll'>
					<svg
						className='er-map-svg'
						width={map.width}
						height={map.height}
						viewBox={`0 0 ${map.width} ${map.height}`}
						aria-label='Topics von gaeco rund um den Event Router'
						onClick={() => setSel(undefined)}
					>
						{map.heads.map((h) => (
							<text key={`${h.x}:${h.y}`} className='er-map-col' x={h.x} y={h.y}>{h.text}</text>
						))}
						{map.toggle && (
							<text
								className='er-map-toggle'
								x={map.toggle.x}
								y={map.toggle.y}
								role='button'
								tabIndex={0}
								onClick={(e) => {
									e.stopPropagation()
									setOpen(fold)
								}}
								onKeyDown={(e) => e.key === 'Enter' && setOpen(fold)}
							>
								{fold ? 'aufklappen' : 'zuklappen'}
							</text>
						)}
						{map.separator != null && <line className='er-map-sep' x1={PAD} x2={map.width - PAD} y1={map.separator} y2={map.separator} />}

						{map.edges.map((e) => (
							<g
								key={e.key}
								className={`er-edge${e.own ? ' er-own' : ''}${e.health ? ` er-h-${e.health}` : ''}${e.waiting ? ' er-waiting' : ''}${sel?.key === e.key ? ' er-sel' : ''}${dim(e.key)}`}
								{...hover(e.key)}
								onClick={(ev) => {
									ev.stopPropagation()
									select(e.key)
								}}
							>
								<path className={`er-edge-base${e.unmeasured ? ' unmeasured' : ''}`} d={e.d} strokeWidth={e.waiting ? 3 : e.width} />
								{e.live && <path className='er-edge-flow' d={e.d} />}
								<path className='er-edge-hit' d={e.d} />
							</g>
						))}
						{/* Labels above every edge, so no edge runs through one. */}
						{map.edges.map(
							(e) =>
								e.label && (
									<text key={e.key} className={`er-edge-label er-h-${e.health}${dim(e.key)}`} x={e.label.x} y={e.label.y} textAnchor={e.label.anchor}>
										{e.label.text}
									</text>
								),
						)}

						{map.writers.map(({ app, topics, box }) => {
							const written = sum(topics, (t) => t.writeRate)
							return (
								<Node key={app} box={box} className={`er-node-app${app === router.module ? ' er-own' : ''} ${node(`w:${app}`, writerHealth(topics))}`} {...pick(`w:${app}`)}>
									<div className='er-node-title'>{app === router.module ? 'Event Router' : app}</div>
									{written > 0 && <div className='er-node-line'>{rate(written)}</div>}
								</Node>
							)
						})}

						{map.topics.map(({ t, box }) => (
							<Node
								key={t.topic}
								box={box}
								className={`er-node-topic${t.own ? ' er-own' : ''}${t.deleted ? ' er-deleted' : ''} ${node(topicKey(t.topic), topicHealth(t, m))}`}
								{...pick(topicKey(t.topic))}
							>
								<div className='er-node-title'>{nodeTitle(t)}</div>
								<TopicLine t={t} m={m} />
							</Node>
						))}

						{map.folded && (
							<Node
								box={map.folded.box}
								className={`er-node-topic er-own ${node(topicKey(FOLD), map.folded.topics.reduce<Health>((h, t) => worse(h, topicHealth(t, m)), 'none'))}`}
								{...pick(topicKey(FOLD))}
							>
								<div className='er-node-title'>{map.folded.topics.length} Use Cases</div>
								<div className='er-node-line'>
									<Figures end={sum(map.folded.topics, (t) => t.end)} rate={sum(map.folded.topics, (t) => t.writeRate)} />
								</div>
							</Node>
						)}

						<Node box={map.router} className={`er-node-router er-own ${node('router', phaseHealth(router.phase))}`} {...pick('router')}>
							<div className='er-node-head'>
								<span className='er-node-title'>Event Router</span>
								{router.phase !== 'Routing' && waits.length === 0 && <span className={`er-pill ${phaseClass(router.phase)}`}>{phaseLabel[router.phase] ?? router.phase}</span>}
							</div>
							<div className='er-node-line'>
								{waits.length > 0 ? (
									<span className='er-h-text er-h-stalled'>wartet auf {waits.map((w) => projectionLabel[w.projection]).join(', ')}</span>
								) : (
									<>
										{rate(router.perSecond)} <span className='er-muted'>· {compact(router.store.nodes)} Knoten</span>
									</>
								)}
							</div>
						</Node>

						{map.readers.map(({ band, r, box }) => (
							<Node key={`${band}:${r.app}`} box={box} className={`er-node-app${r.own ? ' er-own' : ''} ${node(`r:${band}:${r.app}`, readerHealth(r))}`} {...pick(`r:${band}:${r.app}`)}>
								<div className='er-node-title'>{r.own ? 'Event Router' : r.app}</div>
								<ReaderLine r={r} />
							</Node>
						))}

						{map.hints.map((h) => (
							<Node key={h.title} box={h.box} className='er-node-hint' title={h.text}>
								<div className='er-node-title er-warn'>{h.title}</div>
								<div className='er-node-line'>{refusal(h.text)}</div>
							</Node>
						))}
						{map.empty.map((e) => (
							<Node key={e.text} box={e.box} className='er-node-empty'>{e.text}</Node>
						))}
					</svg>
				</div>
				{tipTarget && tip.key !== sel?.key && (
					<div
						className='er-tip'
						style={tip.x > (wrap.current?.clientWidth ?? 0) - 300 ? { right: (wrap.current?.clientWidth ?? 0) - tip.x + 14, top: tip.y + 14 } : { left: tip.x + 14, top: tip.y + 14 }}
					>
						<Brief target={tipTarget} m={m} />
					</div>
				)}
				{sel && selTarget && (
					<div className={`er-panel-rail ${sel.side}`}>
						<aside className='er-panel' aria-label='Details' onClick={(e) => e.stopPropagation()}>
							<Details
								target={selTarget}
								m={m}
								actions={{
									onModule,
									onFilter: (q) => {
										setQuery(q)
										setSel(undefined)
									},
									onUnfold: () => {
										setOpen(true)
										setSel(undefined)
									},
									onClose: () => setSel(undefined),
								}}
							/>
						</aside>
					</div>
				)}
			</div>
		</div>
	)
}

/** Messages so far, and the rate while something is written. */
function Figures({ end, rate: perSecond }: { end: number | null; rate: number | null }) {
	return (
		<>
			<span className='er-muted'>{compact(end)}</span>
			{(perSecond ?? 0) > 0 && ` · ${rate(perSecond ?? 0)}`}
		</>
	)
}

/** One or two figures: how far the router is behind on an inbox, else its rate or when it last got something. */
function TopicLine({ t, m }: { t: FlowTopic; m: Model }) {
	if (t.error) return <div className={`er-node-line er-h-text er-h-${topicHealth(t, m)}`}>{refusal(t.error)}</div>
	if (t.deleted)
		return (
			<div className='er-node-line er-muted'>
				gelöscht · {compact(t.end)}
			</div>
		)
	const w = m.waiting.get(t.topic)
	if (w) return <div className='er-node-line er-h-text er-h-stalled'>Router wartet{w.rebuilding ? ': Neuaufbau' : ''}</div>
	if (t.inbox) {
		const own = m.into.get(t.topic)?.map((x) => x.read) ?? [inboxRead(t)!]
		const r = worst(own)
		if ((r.lag ?? 0) > 0)
			return (
				<div className={`er-node-line er-h-text er-h-${readHealth(r)}`}>
					{compact(r.lag)} zurück{r.catchUpSeconds != null && ` · ${estimate(r)}`}
				</div>
			)
		if (t.inbox.perSecond > 0 || (t.writeRate ?? 0) > 0) return <div className='er-node-line'>{rate(Math.max(t.inbox.perSecond, t.writeRate ?? 0))}</div>
		return <div className='er-node-line er-muted'>{t.inbox.lastAt ? ago(t.inbox.lastAt, m.flow.at) : 'noch nichts'}</div>
	}
	return (
		<div className='er-node-line'>
			<Figures end={t.end} rate={t.writeRate} />
		</div>
	)
}

/** How far behind the app is in all and when its slowest read has caught up; the colour says whether it does. Nothing when current. */
function ReaderLine({ r }: { r: ReaderApp }) {
	const reads = [...r.reads.values()].flat().map((x) => x.read)
	const h = readerHealth(r)
	const { lag, slowest } = behindOf(reads)
	if (lag > 0)
		return (
			<div className={`er-node-line er-h-text er-h-${h}`}>
				{compact(lag)} zurück{slowest != null && ` · ~${duration(slowest)}`}
			</div>
		)
	if (h === 'none') return <div className='er-node-line er-muted'>{r.groups.some((g) => g.error) ? 'keine Rechte' : 'nicht messbar'}</div>
	return null
}

/** An HTML box inside the SVG, so text can ellipsize. */
function Node({ box, className, children, ...rest }: { box: Box; className: string; children: ReactNode } & HTMLAttributes<HTMLDivElement>) {
	return (
		<foreignObject x={box.x} y={box.y} width={box.w} height={box.h}>
			<div className={`er-node ${className}`} {...rest}>
				{children}
			</div>
		</foreignObject>
	)
}
