// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

import { useEffect, useState } from 'react'
import { api, batchModeLabel, batchModes, batchStatusLabel, conflictKindLabel, inboxEventTypes, sendDecisionLabel } from './api'
import type { Batch, BatchMode, Classification, Conflict, InboxEventType, SendRequest, SendResult } from './api'
import { Chip, num, shown, useUseCases } from './common'

const newBatchId = () => `debug-${crypto.randomUUID().slice(0, 8)}`

type NodeStatusChoice = '' | 'Archived' | 'Active'

/** The fields of an event type, as on the wire; the router adds the common ones. */
function templateOf(eventType: InboxEventType, classification: string): Record<string, unknown> {
	switch (eventType) {
		case 'NodeUpserted':
			return { NodeId: crypto.randomUUID(), Classification: classification, Values: {} }
		case 'NodeDeleted':
			return { NodeId: '<node id>' }
		case 'RelationUpserted':
		case 'RelationDeleted':
			return { Subject: '<subject id>', Predicate: '<object property IRI>', Object: '<object id>' }
		case 'BatchCompleted':
			return { Mode: 'Snapshot' }
	}
}

const meaning: Record<InboxEventType, string> = {
	NodeUpserted:
		'Setzt die genannten Werte. Ohne basedOn behauptet die Quelle zudem den Knoten (legt ihn an, wenn er fehlt); mit basedOn ändert sie einen bestehenden. Status Archived archiviert von Hand, Active stellt wieder her (nur wer archiviert hat).',
	NodeDeleted: 'Zieht die Aussage der Quelle zurück: Existenz und ihre Werte, auch mit basedOn (dann nur mit Konfliktprüfung).',
	RelationUpserted: 'Die Quelle behauptet die Relation.',
	RelationDeleted: 'Die Quelle zieht die Relation zurück.',
	BatchCompleted:
		'Schließt den Batch batchId. Snapshot: der vollständige Stand der Quelle, was fehlt, wird zurückgezogen; ein leerer Snapshot entfernt die Quelle. Changes: nur Änderungen, nichts wird zurückgezogen.',
}

/**
 * Sends an inbox event as module `debug`; the router processes it at once, like an event from its
 * inbox. The source is a sub-source: the effective source is `debug/{source}`, or `debug` without it.
 * Without actor it counts as `debug-ui`.
 */
export default function Send({ token }: { token: string | undefined }) {
	const { useCases } = useUseCases(token)
	const [useCase, setUseCase] = useState('')
	const [classifications, setClassifications] = useState<Classification[]>([])
	const [classification, setClassification] = useState('')
	const [properties, setProperties] = useState<string[]>([])
	const [property, setProperty] = useState('')
	const [eventType, setEventType] = useState<InboxEventType>('NodeUpserted')
	const [source, setSource] = useState('')
	const [actor, setActor] = useState('')
	const [basedOn, setBasedOn] = useState('')
	const [batchId, setBatchId] = useState('')
	const [status, setStatus] = useState<NodeStatusChoice>('')
	const [mode, setMode] = useState<BatchMode>('Snapshot')
	const [body, setBody] = useState('')
	const [busy, setBusy] = useState(false)
	const [result, setResult] = useState<SendResult>()
	const [error, setError] = useState<string>()

	useEffect(() => {
		if (useCases.length > 0) setUseCase((current) => current || useCases[0].id)
	}, [useCases])

	useEffect(() => {
		if (!useCase) return
		api<Classification[]>(token, `classifications?useCase=${useCase}`)
			.then((list) => {
				// Refetched with every token refresh: keep the choice, or the template effect overwrites the edited body.
				setClassifications(list)
				setClassification((current) => (list.some((c) => c.identifier === current) ? current : (list[0]?.identifier ?? '')))
			})
			.catch(() => undefined)
	}, [token, useCase])

	useEffect(() => {
		if (!classification) return setProperties([])
		api<string[]>(token, `properties?classification=${encodeURIComponent(classification)}`)
			.then((list) => {
				setProperties(list)
				setProperty((current) => (list.includes(current) ? current : (list[0] ?? '')))
			})
			.catch(() => undefined)
	}, [token, classification])

	// BatchCompleted closes a batch, so it needs one.
	const template = () => {
		if (eventType === 'BatchCompleted' && !batchId) setBatchId(newBatchId())
		setBody(JSON.stringify(templateOf(eventType, classification), null, 2))
	}

	useEffect(template, [eventType, classification])

	const addProperty = () => {
		try {
			const value = JSON.parse(body)
			if (eventType !== 'NodeUpserted') throw new Error('Werte gibt es nur bei NodeUpserted.')
			value.Values = { ...value.Values, [property]: '' }
			setBody(JSON.stringify(value, null, 2))
			setError(undefined)
		} catch (e) {
			setError(e instanceof SyntaxError ? 'Body ist kein gültiges JSON.' : (e as Error).message)
		}
	}

	const send = async () => {
		setResult(undefined)
		setError(undefined)
		let parsed: unknown
		try {
			parsed = JSON.parse(body || '{}')
		} catch {
			return setError('Body ist kein gültiges JSON.')
		}
		if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return setError('Body ist ein JSON-Objekt.')
		if (basedOn.trim() && !/^\d+$/.test(basedOn.trim())) return setError('basedOn ist eine Knotenversion (ganze Zahl).')
		const fields = parsed as Record<string, unknown>
		// The form's choices, unless the body has them.
		if (eventType === 'NodeUpserted' && status && fields['Status'] === undefined) fields['Status'] = status
		if (eventType === 'BatchCompleted' && fields['Mode'] === undefined) fields['Mode'] = mode
		const request: SendRequest = {
			useCase,
			eventType,
			body: fields,
			source: source.trim() || undefined,
			actor: actor.trim() || undefined,
			basedOn: basedOn.trim() ? Number(basedOn.trim()) : undefined,
			batchId: batchId.trim() || undefined,
		}
		setBusy(true)
		try {
			setResult(await api<SendResult>(token, 'send', { method: 'POST', body: JSON.stringify(request) }))
		} catch (e) {
			setError((e as Error).message)
		} finally {
			setBusy(false)
		}
	}

	return (
		<>
			<section className='er-card'>
				<h2>Event senden</h2>
				<p className='er-muted'>
					Geht als Modul <code>debug</code> direkt in den Router und wird wie jedes Event geprüft. Der Body hat die Felder des Typs wie auf dem
					Draht (PascalCase); UseCaseId, Source, Actor, BatchId und BasedOn ergänzt der Router aus dem Formular, die Event-ID ist der Header
					ce_id. Mit batchId gehört das Event zum Batch; angewendet wird er mit BatchCompleted. Angezeigt wird, was der Router in seiner
					Datenbank festhält.
				</p>
				<div className='er-form'>
					<label>Typ
						<select value={eventType} onChange={(e) => setEventType(e.target.value as InboxEventType)}>
							{inboxEventTypes.map((t) => <option key={t}>{t}</option>)}
						</select>
					</label>
					<label>Use Case
						<select value={useCase} onChange={(e) => setUseCase(e.target.value)}>
							{useCases.map((u) => <option key={u.id} value={u.id}>{u.name}</option>)}
						</select>
					</label>
					<label>Klassifikation
						<select value={classification} onChange={(e) => setClassification(e.target.value)}>
							{classifications.map((c) => (
								<option key={c.identifier} value={c.identifier}>{(c.name ?? c.identifier) + (c.defined ? '' : ' (nicht definiert)')}</option>
							))}
						</select>
					</label>
					<label>Property
						<span className='er-inline'>
							<select value={property} onChange={(e) => setProperty(e.target.value)}>
								{properties.map((p) => <option key={p}>{p}</option>)}
							</select>
							<button type='button' title='In Values einfügen' onClick={addProperty}>Wert</button>
						</span>
					</label>
					<label>Status
						<select value={status} disabled={eventType !== 'NodeUpserted'} onChange={(e) => setStatus(e.target.value as NodeStatusChoice)}>
							<option value=''>unverändert</option>
							<option value='Archived'>Archived (archivieren)</option>
							<option value='Active'>Active (wiederherstellen)</option>
						</select>
					</label>
					<label>Sub-Quelle
						<input type='text' className='mono' placeholder='leer: Quelle debug' value={source} onChange={(e) => setSource(e.target.value)} />
					</label>
					<label>Akteur
						<input type='text' className='mono' placeholder='debug-ui' value={actor} onChange={(e) => setActor(e.target.value)} />
					</label>
					<label>basedOn (Knotenversion)
						<input type='text' inputMode='numeric' className='mono' placeholder='gesehene Version' value={basedOn} onChange={(e) => setBasedOn(e.target.value)} />
					</label>
					<label>batchId
						<span className='er-inline'>
							<input type='text' className='mono' placeholder='leer: Einzeländerung' value={batchId} onChange={(e) => setBatchId(e.target.value)} />
							<button type='button' title='Neue batchId' onClick={() => setBatchId(newBatchId())}>Neu</button>
						</span>
					</label>
					<label>Modus (BatchCompleted)
						<select value={mode} disabled={eventType !== 'BatchCompleted'} onChange={(e) => setMode(e.target.value as BatchMode)}>
							{batchModes.map((m) => <option key={m} value={m}>{batchModeLabel[m]}</option>)}
						</select>
					</label>
				</div>
				<p className='er-muted'>{meaning[eventType]}</p>
				<textarea rows={12} spellCheck={false} value={body} onChange={(e) => setBody(e.target.value)} />
				<div className='er-filters'>
					<button type='button' onClick={template}>Vorlage</button>
					<button type='button' className='primary' disabled={busy || !useCase} onClick={send}>Senden</button>
					{error && <span className='er-bad'>{error}</span>}
				</div>
				{result && <SendResultView result={result} />}
			</section>
			<BatchHelper token={token} useCase={useCase} classification={classification} property={property} source={source} actor={actor} />
		</>
	)
}

function SendResultView({ result }: { result: SendResult }) {
	return (
		<div className='er-result'>
			<dl>
				<dt>Event-ID</dt><dd className='mono'>{result.eventId}</dd>
				<dt>Batch</dt><dd className='mono'>{result.batchId ?? '–'}</dd>
			</dl>
			<DecisionView result={result} />
			<details>
				<summary>Gesendet ({result.eventType})</summary>
				<pre className='mono'>{JSON.stringify(result.sent, null, 2)}</pre>
			</details>
		</div>
	)
}

/** The decision as the router recorded it: the batch row and the conflicts the event or batch opened. */
function DecisionView({ result }: { result: SendResult }) {
	const batch = result.batch
	if (!result.result || !batch) return <p className='er-muted'>Kein Eintrag beim Router.</p>
	return (
		<>
			<h3>
				<Chip kind={result.result === 'accepted' ? 'applied' : result.result === 'conflict' ? 'open' : result.result}>
					{sendDecisionLabel[result.result] ?? result.result}
				</Chip>
				{batch.single ? (
					<span className='er-muted'> · Einzeländerung</span>
				) : (
					<span className='er-muted'> · {num(batch.staged)} Events{batch.mode && ` · ${batchModeLabel[batch.mode] ?? batch.mode}`}</span>
				)}
				{batch.status === 'applied' && <span className='er-muted'> · {num(batch.nodes)} Knoten, {num(batch.relations)} Relationen</span>}
			</h3>
			<p className='er-muted'>Quelle <span className='mono'>{batch.source}</span></p>
			{batch.reasons.length > 0 && <ul className='er-reasons er-bad'>{batch.reasons.map((r, i) => <li key={i}>{r}</li>)}</ul>}
			{result.conflicts.length > 0 && <ConflictList conflicts={result.conflicts} />}
		</>
	)
}

function ConflictList({ conflicts }: { conflicts: Conflict[] }) {
	return (
		<table>
			<thead>
				<tr><th>Konflikt</th><th>Art</th><th>Knoten</th><th>Betrifft</th><th>Aktuell</th><th>Quelle</th><th className='num'>Version</th><th>Gewollt</th></tr>
			</thead>
			<tbody>
				{conflicts.map((c) => (
					<tr key={c.id}>
						<td className='mono'>{c.id}</td>
						<td>{conflictKindLabel[c.kind] ?? c.kind}</td>
						<td className='mono'>{c.node}</td>
						<td className='mono wrap'>{c.property ?? (c.predicate ? `${c.predicate.split(/[#/]/).pop()} → ${c.object}` : 'Archiv')}</td>
						<td className='mono'>{shown(c.current.value)}</td>
						<td className='mono'>{c.current.source ?? '–'}</td>
						<td className='num'>{num(c.current.version)}</td>
						<td className='mono'>{c.other.removed ? '(entfernt)' : shown(c.other.value)}</td>
					</tr>
				))}
			</tbody>
		</table>
	)
}

/**
 * Sends n events under one batchId (NodeUpserted of the chosen classification, or NodeDeleted of the
 * same ids), then BatchCompleted with the chosen mode, and shows what became of the batch. A snapshot
 * batch replaces what the source delivered before; a change batch withdraws nothing.
 */
function BatchHelper({
	token,
	useCase,
	classification,
	property,
	source,
	actor,
}: {
	token: string | undefined
	useCase: string
	classification: string
	property: string
	source: string
	actor: string
}) {
	const [count, setCount] = useState('3')
	const [prefix, setPrefix] = useState('')
	const [value, setValue] = useState('')
	const [kind, setKind] = useState<'NodeUpserted' | 'NodeDeleted'>('NodeUpserted')
	const [mode, setMode] = useState<BatchMode>('Snapshot')
	const [complete, setComplete] = useState(true)
	const [busy, setBusy] = useState(false)
	const [log, setLog] = useState<{ ok: boolean; text: string }[]>([])
	const [batchId, setBatchId] = useState<string>()
	const [batch, setBatch] = useState<Batch>()
	const [decision, setDecision] = useState<SendResult>()

	const post = (eventType: InboxEventType, id: string, body: Record<string, unknown>) =>
		api<SendResult>(token, 'send', {
			method: 'POST',
			body: JSON.stringify({ useCase, eventType, body, batchId: id, source: source.trim() || undefined, actor: actor.trim() || undefined } satisfies SendRequest),
		})

	const lookUp = async (id: string) => {
		const batches = await api<Batch[]>(token, `batches?${new URLSearchParams({ useCase, take: '100' })}`)
		setBatch(batches.find((b) => b.batchId === id && !b.single))
	}

	const step = async (text: string, action: () => Promise<unknown>) => {
		await action()
		setLog((current) => [...current, { ok: true, text }])
	}

	const start = async () => {
		const n = Number(count)
		if (!Number.isInteger(n) || n < 0 || n > 1000) return setLog([{ ok: false, text: 'Anzahl: 0 bis 1000.' }])
		if (kind === 'NodeUpserted' && !classification) return setLog([{ ok: false, text: 'Erst eine Klassifikation wählen.' }])
		if (kind === 'NodeDeleted' && !prefix.trim()) return setLog([{ ok: false, text: 'NodeDeleted braucht das ID-Präfix eines früheren Batches.' }])
		const id = newBatchId()
		const values = property && value ? { [property]: value } : undefined
		setBatchId(id)
		setBatch(undefined)
		setDecision(undefined)
		setLog([])
		setBusy(true)
		try {
			await step(`${n} × ${kind} mit BatchId ${id}`, async () => {
				for (let i = 1; i <= n; i++) {
					const nodeId = `${prefix.trim() || id}-${i}`
					await post(kind, id, kind === 'NodeUpserted' ? { NodeId: nodeId, Classification: classification, ...(values ? { Values: values } : {}) } : { NodeId: nodeId })
				}
			})
			if (complete) await step(`BatchCompleted (${batchModeLabel[mode]})`, async () => setDecision(await post('BatchCompleted', id, { Mode: mode })))
			await lookUp(id)
		} catch (e) {
			setLog((current) => [...current, { ok: false, text: (e as Error).message }])
		} finally {
			setBusy(false)
		}
	}

	return (
		<section className='er-card'>
			<h2>Batch senden</h2>
			<p className='er-muted'>
				n Events mit derselben BatchId, dann BatchCompleted mit dem Modus; einen Start-Marker gibt es nicht. NodeUpserted legt Knoten der
				gewählten Klassifikation an; NodeDeleted zieht die Knoten eines früheren Batches mit demselben ID-Präfix zurück. Ein Snapshot ist der
				vollständige Stand der Quelle: was sie vorher geliefert hat und hier fehlt, wird zurückgezogen; 0 Knoten entfernt die Quelle. Ein
				Änderungs-Batch zieht nichts zurück. Ohne BatchCompleted bleibt der Batch sammelnd. Use Case, Klassifikation, Property, Sub-Quelle und
				Akteur kommen aus dem Formular oben.
			</p>
			<div className='er-form'>
				<label>Events
					<select value={kind} onChange={(e) => setKind(e.target.value as 'NodeUpserted' | 'NodeDeleted')}>
						<option>NodeUpserted</option>
						<option>NodeDeleted</option>
					</select>
				</label>
				<label>Anzahl Knoten
					<input type='number' min={0} max={1000} value={count} onChange={(e) => setCount(e.target.value)} />
				</label>
				<label>ID-Präfix
					<input type='text' className='mono' placeholder='die batchId' value={prefix} onChange={(e) => setPrefix(e.target.value)} />
				</label>
				<label>Wert für {property || 'die Property'}
					<input type='text' className='mono' placeholder='leer: nur Existenz' value={value} disabled={kind !== 'NodeUpserted'} onChange={(e) => setValue(e.target.value)} />
				</label>
				<label>Modus
					<select value={mode} onChange={(e) => setMode(e.target.value as BatchMode)}>
						{batchModes.map((m) => <option key={m} value={m}>{batchModeLabel[m]}</option>)}
					</select>
				</label>
			</div>
			<div className='er-filters'>
				<label className='er-check'><input type='checkbox' checked={complete} onChange={(e) => setComplete(e.target.checked)} /> mit BatchCompleted</label>
				<button type='button' className='primary' disabled={busy || !useCase} onClick={start}>Batch senden</button>
				{batchId && <button type='button' disabled={busy} onClick={() => lookUp(batchId)}>Status neu laden</button>}
			</div>
			{log.length > 0 && (
				<ul className='er-log'>
					{log.map((l, i) => <li key={i} className={l.ok ? '' : 'er-bad'}>{l.text}</li>)}
				</ul>
			)}
			{batchId && !busy && (
				<div className='er-result'>
					{batch ? (
						<>
							<h3>
								<Chip kind={batch.status}>{batchStatusLabel[batch.status] ?? batch.status}</Chip> <span className='mono'>{batch.batchId}</span>
							</h3>
							<dl>
								<dt>Gesammelt</dt><dd>{num(batch.staged)}</dd>
								<dt>Modus</dt><dd>{batch.mode ? batchModeLabel[batch.mode] ?? batch.mode : 'BatchCompleted fehlt noch'}</dd>
								<dt>Knoten / Relationen</dt><dd>{num(batch.nodes)} / {num(batch.relations)}</dd>
								<dt>Konflikte</dt><dd className={batch.conflicts > 0 ? 'er-warn' : ''}>{num(batch.conflicts)}</dd>
							</dl>
							{batch.reasons.length > 0 && <ul className='er-reasons er-bad'>{batch.reasons.map((r, i) => <li key={i}>{r}</li>)}</ul>}
						</>
					) : (
						<p className='er-muted'>Batch {batchId} ist (noch) nicht in der Liste.</p>
					)}
					{decision?.conflicts && decision.conflicts.length > 0 && <ConflictList conflicts={decision.conflicts} />}
				</div>
			)}
		</section>
	)
}
