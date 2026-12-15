// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

import { useCallback, useEffect, useState } from 'react'
import { api, conflictKindLabel, conflictStatusLabel, conflictStatuses } from './api'
import type { Conflict, ConflictSide, ResolveRequest } from './api'
import { Chip, NodeLink, UseCaseSelect, num, short, shown, usePoll, useUseCases, when } from './common'

/** The conflicts the router collected in its database, and how they were closed. */
export default function Conflicts({
	token,
	useCase,
	setUseCase,
	onNode,
}: {
	token: string | undefined
	useCase: string
	setUseCase: (useCase: string) => void
	onNode: (id: string) => void
}) {
	const { useCases, name } = useUseCases(token)
	const [status, setStatus] = useState('open')
	const [live, setLive] = useState(true)
	const [conflicts, setConflicts] = useState<Conflict[]>([])
	const [selected, setSelected] = useState<Conflict>()

	const load = useCallback(async () => {
		const query = new URLSearchParams({ status, take: '200' })
		if (useCase) query.set('useCase', useCase)
		try {
			const list = await api<Conflict[]>(token, `conflicts?${query}`)
			setConflicts(list)
			setSelected((current) => current && (list.find((c) => c.id === current.id) ?? current))
		} catch {
			// The header shows why the API is not reachable.
		}
	}, [token, useCase, status])

	usePoll(load, live)

	return (
		<>
			<div className='er-filters'>
				<UseCaseSelect useCases={useCases} value={useCase} onChange={setUseCase} />
				<select value={status} onChange={(e) => setStatus(e.target.value)}>
					<option value=''>Alle Status</option>
					{conflictStatuses.map((s) => <option key={s} value={s}>{conflictStatusLabel[s]}</option>)}
				</select>
				<label className='er-check'><input type='checkbox' checked={live} onChange={(e) => setLive(e.target.checked)} /> live</label>
			</div>
			<ConflictTable conflicts={conflicts} selected={selected} onSelect={setSelected} onNode={onNode} useCaseName={name} />
			{selected && (
				<ConflictDetail
					token={token}
					conflict={selected}
					useCaseName={name}
					onNode={onNode}
					onResolved={(c) => {
						setSelected(c)
						load()
					}}
				/>
			)}
		</>
	)
}

export function ConflictTable({
	conflicts,
	selected,
	onSelect,
	onNode,
	useCaseName,
}: {
	conflicts: Conflict[]
	selected: Conflict | undefined
	onSelect: (conflict: Conflict) => void
	onNode?: (id: string) => void
	useCaseName?: (id: string) => string
}) {
	const columns = 8 + (onNode ? 1 : 0) + (useCaseName ? 1 : 0)
	return (
		<table className='er-clickable'>
			<thead>
				<tr>
					<th>Erstellt</th><th>Status</th>{useCaseName && <th>Use Case des Absenders</th>}{onNode && <th>Knoten</th>}<th>Art</th><th>Betrifft</th>
					<th>Aktuell</th><th>Absender</th><th>Quelle</th><th>Modul</th>
				</tr>
			</thead>
			<tbody>
				{conflicts.length === 0 && <tr><td colSpan={columns} className='er-muted'>Keine Konflikte.</td></tr>}
				{conflicts.map((c) => (
					<tr key={c.id} className={selected?.id === c.id ? 'selected' : ''} onClick={() => onSelect(c)}>
						<td>{when(c.createdAt)}</td>
						<td><Chip kind={c.status}>{conflictStatusLabel[c.status] ?? c.status}</Chip></td>
						{useCaseName && <td>{useCaseName(c.useCase)}</td>}
						{onNode && <td><NodeLink id={c.node} onOpen={onNode} /></td>}
						<td>{conflictKindLabel[c.kind] ?? c.kind}</td>
						<td className='wrap'>{short(subject(c), 40)}</td>
						<td className='mono'>{short(sideValue(c.current), 30)}</td>
						<td className='mono'>{short(sideValue(c.other), 30)}</td>
						<td className='mono'>{short(c.other.source, 24)}</td>
						<td className='mono'>{c.app}</td>
					</tr>
				))}
			</tbody>
		</table>
	)
}

/** What a conflict is about: the property, the relation, or the node's archive. */
const subject = (c: Conflict) =>
	c.kind === 'value' ? (c.property ?? '–') : c.kind === 'relation' ? `${(c.predicate ?? '').split(/[#/]/).pop()} → ${c.object}` : 'Archiv'

/** A side's value; a withdrawn value is not "explicitly empty". */
const sideValue = (side: ConflictSide | null) => (side?.removed ? '(entfernt)' : shown(side?.value))

/**
 * Base, current and the sender's side by side, and the decision which side wins. The router applies it as
 * its own change and publishes it like any change.
 */
export function ConflictDetail({
	token,
	conflict,
	useCaseName,
	onNode,
	onResolved,
}: {
	token: string | undefined
	conflict: Conflict
	useCaseName?: (id: string) => string
	onNode?: (id: string) => void
	onResolved: (conflict: Conflict) => void
}) {
	const [value, setValue] = useState('')
	const [busy, setBusy] = useState(false)
	const [result, setResult] = useState<{ ok: boolean; text: string }>()
	const open = conflict.status === 'open'

	useEffect(() => {
		setValue(conflict.other.value ?? '')
		setResult(undefined)
	}, [conflict.id, conflict.other.value])

	const resolve = async (request: ResolveRequest, label: string) => {
		setBusy(true)
		try {
			const updated = await api<Conflict>(token, `conflicts/${encodeURIComponent(conflict.id)}/resolve`, {
				method: 'POST',
				body: JSON.stringify(request),
			})
			setResult({ ok: true, text: `${label}: Konflikt ist jetzt ${conflictStatusLabel[updated.status] ?? updated.status}.` })
			onResolved(updated)
		} catch (e) {
			setResult({ ok: false, text: (e as Error).message })
		} finally {
			setBusy(false)
		}
	}

	return (
		<section className='er-card er-detail'>
			<h3>
				<Chip kind={conflict.status}>{conflictStatusLabel[conflict.status] ?? conflict.status}</Chip>{' '}
				{conflictKindLabel[conflict.kind] ?? conflict.kind}-Konflikt · {subject(conflict)} an{' '}
				{onNode ? <NodeLink id={conflict.node} onOpen={onNode} /> : <span className='mono'>{conflict.node}</span>}
			</h3>
			<dl>
				<dt>Konflikt</dt><dd className='mono'>{conflict.id}</dd>
				<dt>Use Case des Absenders</dt><dd>{useCaseName ? useCaseName(conflict.useCase) : <span className='mono'>{conflict.useCase}</span>}</dd>
				<dt>Modul</dt><dd className='mono'>{conflict.app}</dd>
				<dt>Ausgelöst von</dt><dd className='mono'>{conflict.causedBy}</dd>
				<dt>Erstellt</dt><dd>{when(conflict.createdAt)}</dd>
				{conflict.closedAt && (
					<>
						<dt>Geschlossen</dt><dd>{when(conflict.closedAt)} von {conflict.closedByName ?? <span className='mono'>{conflict.closedBy ?? '–'}</span>}</dd>
						{conflict.kind === 'value' && (<><dt>Wert danach</dt><dd className='mono'>{shown(conflict.resolvedValue)}</dd></>)}
					</>
				)}
			</dl>
			<div className='er-sides'>
				<Side title='Basis' side={conflict.base} />
				<Side title='Aktuell' side={conflict.current} />
				<Side title='Absender' side={conflict.other} />
			</div>
			<div className='er-filters'>
				<button type='button' disabled={!open || busy} onClick={() => resolve({ choice: 'current' }, 'Aktuell gewinnt')}>
					Aktuell gewinnt <span className='mono'>{short(sideValue(conflict.current), 20)}</span>
				</button>
				<button type='button' disabled={!open || busy} onClick={() => resolve({ choice: 'other' }, 'Absender gewinnt')}>
					Absender gewinnt <span className='mono'>{short(sideValue(conflict.other), 20)}</span>
				</button>
				{conflict.kind === 'value' && (
					<span className='er-inline'>
						<input type='text' className='mono' aria-label='Eigener Wert' value={value} disabled={!open || busy} onChange={(e) => setValue(e.target.value)} />
						<button type='button' className='primary' disabled={!open || busy} onClick={() => resolve({ choice: 'value', value }, 'Eigener Wert')}>Eigenen Wert</button>
					</span>
				)}
				{!open && <span className='er-muted'>Nur offene Konflikte lassen sich entscheiden.</span>}
				{result && <span className={result.ok ? 'er-ok' : 'er-bad'}>{result.text}</span>}
			</div>
			{open && <p className='er-muted'>{decisionHint(conflict)}</p>}
		</section>
	)
}

/** What deciding does: the router's own change under your name, published on the state topics. */
const decisionHint = (c: Conflict) =>
	'Die Entscheidung ist eine Änderung des Routers mit dir als Akteur und geht wie jede Änderung an alle Use Cases, die den Knoten lesen dürfen. ' +
	(c.kind === 'value'
		? 'Der Wert des Absenders gilt danach mit dessen Quelle, ein eigener Wert mit Quelle core-event-router. '
		: c.kind === 'archive'
			? 'Archivieren oder Wiederherstellen trägt der Router für den Absender ein, mit dessen Quelle. '
			: 'Die Relation behauptet, zieht zurück oder entfernt der Router für den Absender, mit dessen Quelle. ') +
	'Bleibt das Aktuelle, ändert sich nichts; der Use Case des Absenders bekommt den Knoten noch einmal.'

function Side({ title, side }: { title: string; side: ConflictSide | null }) {
	return (
		<div className='er-side'>
			<h4>{title}</h4>
			{!side ? (
				<p className='er-muted'>–</p>
			) : (
				<>
					<div className='er-side-value mono'>{sideValue(side)}</div>
					<dl>
						<dt>Quelle</dt><dd className='mono'>{side.source ?? '–'}</dd>
						<dt>Akteur</dt><dd className='mono'>{short(side.actor, 24) || '–'}</dd>
						<dt>Version</dt><dd>{num(side.version)}</dd>
						<dt>Zeit</dt><dd>{when(side.at)}</dd>
						{side.batchId && (<><dt>Batch</dt><dd className='mono'>{short(side.batchId, 24)}</dd></>)}
						{side.eventId && (<><dt>Event</dt><dd className='mono'>{short(side.eventId, 24)}</dd></>)}
					</dl>
				</>
			)}
		</div>
	)
}
