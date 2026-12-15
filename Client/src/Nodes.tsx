// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

import { Fragment, useCallback, useEffect, useState } from 'react'
import { api, archiveCauseLabel, nodeStatusLabel } from './api'
import type { Conflict, NodeDetail, NodeProperty, NodeStatus, RoutedNode } from './api'
import { ConflictDetail, ConflictTable } from './Conflicts'
import { Chip, NodeLink, UseCaseSelect, num, short, shown, time, useUseCases, when } from './common'

const statusLabel = (status: NodeStatus) => nodeStatusLabel[status] ?? status

/** Finds a node by id, or searches the graph, and shows where every value comes from. */
export default function Nodes({ token, nodeId, onNode }: { token: string | undefined; nodeId: string; onNode: (id: string) => void }) {
	const { useCases, name } = useUseCases(token)
	const [input, setInput] = useState(nodeId)
	const [useCase, setUseCase] = useState('')
	const [found, setFound] = useState<RoutedNode[]>()
	const [searchError, setSearchError] = useState<string>()

	useEffect(() => setInput(nodeId), [nodeId])

	const search = async () => {
		const query = new URLSearchParams({ limit: '100' })
		if (useCase) query.set('useCase', useCase)
		if (input.trim()) query.set('search', input.trim())
		try {
			setFound(await api<RoutedNode[]>(token, `nodes?${query}`))
			setSearchError(undefined)
		} catch (e) {
			setSearchError((e as Error).message)
		}
	}

	return (
		<>
			<div className='er-filters'>
				<UseCaseSelect useCases={useCases} value={useCase} onChange={setUseCase} />
				<input
					type='search'
					placeholder='Knoten-ID (Enter öffnet) oder Suchbegriff'
					value={input}
					onChange={(e) => setInput(e.target.value)}
					onKeyDown={(e) => e.key === 'Enter' && input.trim() && onNode(input.trim())}
				/>
				<button type='button' className='primary' disabled={!input.trim()} onClick={() => onNode(input.trim())}>Öffnen</button>
				<button type='button' onClick={search}>Suchen</button>
				{searchError && <span className='er-bad'>{searchError}</span>}
			</div>
			{found && (
				<table className='er-clickable'>
					<thead>
						<tr><th>Geändert</th><th>ID</th><th>Status</th><th>Klassifikation</th><th className='num'>Version</th><th className='num'>Relationen</th><th>Werte</th></tr>
					</thead>
					<tbody>
						{found.length === 0 && <tr><td colSpan={7} className='er-muted'>Keine Knoten.</td></tr>}
						{found.map((n) => (
							<tr key={n.id} className={nodeId === n.id ? 'selected' : ''} onClick={() => onNode(n.id)}>
								<td>{time(n.updatedAt)}</td>
								<td className='mono'>{n.id}</td>
								<td><Chip kind={n.status}>{statusLabel(n.status)}</Chip></td>
								<td className='wrap'>{n.classificationIdentifier}</td>
								<td className='num'>{num(n.version)}</td>
								<td className='num'>{num(n.relations)}</td>
								<td className='mono'>{short(n.propertiesJson, 80)}</td>
							</tr>
						))}
					</tbody>
				</table>
			)}
			{nodeId && <NodeCard key={nodeId} token={token} id={nodeId} onNode={onNode} useCaseName={name} />}
		</>
	)
}

function NodeCard({
	token,
	id,
	onNode,
	useCaseName,
}: {
	token: string | undefined
	id: string
	onNode: (id: string) => void
	useCaseName: (id: string) => string
}) {
	const [node, setNode] = useState<NodeDetail>()
	const [error, setError] = useState<string>()
	const [expanded, setExpanded] = useState<Set<string>>(() => new Set())
	const [conflict, setConflict] = useState<Conflict>()

	const load = useCallback(async () => {
		try {
			const next = await api<NodeDetail>(token, `nodes/${encodeURIComponent(id)}`)
			setNode(next)
			setConflict((current) => current && (next.conflicts.find((c) => c.id === current.id) ?? current))
			setError(undefined)
		} catch (e) {
			setError((e as Error).message)
		}
	}, [token, id])

	useEffect(() => {
		load()
	}, [load])

	const toggle = (name: string) =>
		setExpanded((current) => {
			const next = new Set(current)
			if (!next.delete(name)) next.add(name)
			return next
		})

	if (!node)
		return (
			<section className='er-card er-detail'>
				<h3 className='mono'>{id}</h3>
				{error ? <p className='er-bad'>{error}</p> : <p className='er-muted'>Lädt …</p>}
			</section>
		)

	return (
		<>
			<section className='er-card er-detail'>
				<div className='er-card-head'>
					<h3>
						<span className='mono'>{node.id}</span>{' '}
						<Chip kind={node.status}>{statusLabel(node.status)}</Chip>
					</h3>
					<button type='button' onClick={load}>Neu laden</button>
				</div>
				{error && <p className='er-bad'>{error}</p>}
				<dl>
					<dt>Klassifikation</dt><dd className='wrap'>{node.classification}</dd>
					<dt>Geliefert über</dt><dd>{useCaseName(node.useCase)} <span className='er-muted mono'>{node.useCase}</span></dd>
					<dt>Version</dt><dd>{num(node.version)}</dd>
					{node.archived && (
						<>
							<dt>Archiviert</dt>
							<dd className='er-warn'>
								{archiveCauseLabel[node.archived.cause] ?? node.archived.cause} von <span className='mono'>{node.archived.by}</span>, {when(node.archived.at)}
							</dd>
						</>
					)}
				</dl>
			</section>

			<div className='er-grid'>
				<section className='er-card'>
					<h2>Existenz</h2>
					<table>
						<thead><tr><th>Quelle</th><th>Seit</th></tr></thead>
						<tbody>
							{node.existence.length === 0 && <tr><td colSpan={2} className='er-muted'>Keine Quelle kennt den Knoten mehr.</td></tr>}
							{node.existence.map((e) => (
								<tr key={e.source}><td className='mono'>{e.source}</td><td>{when(e.since)}</td></tr>
							))}
						</tbody>
					</table>
				</section>
				<section className='er-card'>
					<h2>Relationen</h2>
					<table>
						<thead><tr><th>Subjekt</th><th>Prädikat</th><th>Objekt</th><th>Quellen</th><th className='num'>Version</th></tr></thead>
						<tbody>
							{node.relations.length === 0 && <tr><td colSpan={5} className='er-muted'>Keine Relationen.</td></tr>}
							{node.relations.map((r) => (
								<tr key={`${r.subject}|${r.predicate}|${r.object}`}>
									<td>{r.subject === node.id ? <span className='mono er-muted'>dieser</span> : <NodeLink id={r.subject} onOpen={onNode} />}</td>
									<td title={r.predicate}>{r.predicate.split(/[#/]/).pop()}</td>
									<td>{r.object === node.id ? <span className='mono er-muted'>dieser</span> : <NodeLink id={r.object} onOpen={onNode} />}</td>
									<td className='mono'>{r.sources.join(', ')}</td>
									<td className='num'>{num(r.version)}</td>
								</tr>
							))}
						</tbody>
					</table>
				</section>
			</div>

			<section className='er-card'>
				<h2>Properties</h2>
				<table className='er-clickable'>
					<thead>
						<tr><th>Property</th><th>Wert</th><th className='num'>Geändert in Version</th><th>Gesetzt von</th><th>Akteur</th><th>Zeit</th><th className='num'>Beiträge</th></tr>
					</thead>
					<tbody>
						{node.properties.length === 0 && <tr><td colSpan={7} className='er-muted'>Keine Werte.</td></tr>}
						{node.properties.map((p) => (
							<PropertyRow key={p.name} property={p} open={expanded.has(p.name)} onToggle={() => toggle(p.name)} />
						))}
					</tbody>
				</table>
			</section>

			<section className='er-card'>
				<h2>Konflikte</h2>
				<ConflictTable conflicts={node.conflicts} selected={conflict} onSelect={setConflict} />
			</section>
			{conflict && (
				<ConflictDetail
					token={token}
					conflict={conflict}
					useCaseName={useCaseName}
					onResolved={(c) => {
						setConflict(c)
						load()
					}}
				/>
			)}
		</>
	)
}

function PropertyRow({ property: p, open, onToggle }: { property: NodeProperty; open: boolean; onToggle: () => void }) {
	return (
		<Fragment>
			<tr className={open ? 'selected' : ''} onClick={onToggle}>
				<td>{p.name}</td>
				<td className='mono wrap'>{p.hasValue === false ? <span className='er-muted'>kein Wert</span> : shown(p.value)}</td>
				<td className='num'>{num(p.lastChangedVersion)}</td>
				<td className='mono'>{p.setBy?.source ?? '–'}</td>
				<td className='mono'>{short(p.setBy?.actor, 20) || '–'}</td>
				<td>{when(p.setBy?.at)}</td>
				<td className='num'>{p.contributions.length} {open ? '▾' : '▸'}</td>
			</tr>
			{open && (
				<tr className='er-expanded'>
					<td colSpan={7}>
						<table>
							<thead><tr><th>Quelle</th><th>Wert</th><th className='num'>Version bei Lieferung</th><th>Akteur</th><th>Zeit</th></tr></thead>
							<tbody>
								{p.contributions.length === 0 && <tr><td colSpan={5} className='er-muted'>Kein Beitrag einer Quelle.</td></tr>}
								{p.contributions.map((c) => (
									<tr key={c.source}>
										<td className='mono'>{c.source}{c.source === p.setBy?.source && c.value === p.value && <span className='er-ok'> · gilt</span>}</td>
										<td className='mono wrap'>{shown(c.value)}</td>
										<td className='num'>{num(c.version)}</td>
										<td className='mono'>{short(c.actor, 20) || '–'}</td>
										<td>{when(c.at)}</td>
									</tr>
								))}
							</tbody>
						</table>
					</td>
				</tr>
			)}
		</Fragment>
	)
}
