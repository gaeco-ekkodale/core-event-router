// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

import { Fragment, useCallback, useState } from 'react'
import { api, batchModeLabel, batchStatusLabel, batchStatuses } from './api'
import type { Batch } from './api'
import { Chip, UseCaseSelect, num, short, usePoll, useUseCases, when } from './common'

/** Batches of the modules, staged until their BatchCompleted and then applied or rejected as a whole; and single changes. */
export default function Batches({ token, onConflicts }: { token: string | undefined; onConflicts: (useCase: string) => void }) {
	const { useCases, name } = useUseCases(token)
	const [useCase, setUseCase] = useState('')
	const [status, setStatus] = useState('')
	const [live, setLive] = useState(true)
	const [singles, setSingles] = useState(true)
	const [batches, setBatches] = useState<Batch[]>([])
	const [open, setOpen] = useState<string>()

	const load = useCallback(async () => {
		const query = new URLSearchParams({ take: '100' })
		if (useCase) query.set('useCase', useCase)
		if (status) query.set('status', status)
		try {
			setBatches(await api<Batch[]>(token, `batches?${query}`))
		} catch {
			// The header shows why the API is not reachable.
		}
	}, [token, useCase, status])

	usePoll(load, live)
	const shown = singles ? batches : batches.filter((b) => !b.single)
	const keyOf = (b: Batch) => `${b.module}/${b.batchId}`

	return (
		<>
			<div className='er-filters'>
				<UseCaseSelect useCases={useCases} value={useCase} onChange={setUseCase} />
				<select value={status} onChange={(e) => setStatus(e.target.value)}>
					<option value=''>Alle Status</option>
					{batchStatuses.map((s) => <option key={s} value={s}>{batchStatusLabel[s]}</option>)}
				</select>
				<label className='er-check'><input type='checkbox' checked={singles} onChange={(e) => setSingles(e.target.checked)} /> Einzeländerungen</label>
				<label className='er-check'><input type='checkbox' checked={live} onChange={(e) => setLive(e.target.checked)} /> live</label>
			</div>
			<table className='er-clickable'>
				<thead>
					<tr>
						<th>Status</th><th>Modul · Quelle</th><th>Use Case</th><th>Events</th><th>Gestartet</th><th>Abgeschlossen</th>
						<th className='num'>Knoten</th><th className='num'>Relationen</th><th className='num'>Konflikte</th>
					</tr>
				</thead>
				<tbody>
					{shown.length === 0 && <tr><td colSpan={9} className='er-muted'>Keine Batches.</td></tr>}
					{shown.map((r) => (
						<Fragment key={keyOf(r)}>
							<tr className={open === keyOf(r) ? 'selected' : ''} onClick={() => setOpen(open === keyOf(r) ? undefined : keyOf(r))}>
								<td><Chip kind={r.status}>{batchStatusLabel[r.status] ?? r.status}</Chip></td>
								<td>
									{r.module} <span className='er-muted mono'>· {short(r.source, 28)}</span>
									{r.single && <span className='er-tag'>Einzeländerung</span>}
									{r.mode && <span className='er-tag'>{batchModeLabel[r.mode] ?? r.mode}</span>}
								</td>
								<td>{name(r.useCase)}</td>
								<td>{r.single ? <span className='er-muted'>1</span> : <Staged batch={r} />}</td>
								<td>{when(r.startedAt)}</td>
								<td>{r.closedAt ? when(r.closedAt) : <span className='er-muted'>letztes Event {when(r.lastEventAt)}</span>}</td>
								<td className='num'>{num(r.nodes)}</td>
								<td className='num'>{num(r.relations)}</td>
								<td className={`num ${r.conflicts > 0 ? 'er-warn' : ''}`}>
									{r.conflicts > 0 ? (
										<button
											type='button'
											className='er-link'
											title='Konflikte dieses Use Cases'
											onClick={(e) => {
												e.stopPropagation()
												onConflicts(r.useCase)
											}}
										>
											{num(r.conflicts)}
										</button>
									) : (
										num(r.conflicts)
									)}
								</td>
							</tr>
							{open === keyOf(r) && (
								<tr className='er-expanded'>
									<td colSpan={9}>
										<dl>
											<dt>{r.single ? 'Event' : 'Batch'}</dt><dd className='mono'>{r.batchId}</dd>
											{!r.single && (<><dt>Modus</dt><dd>{r.mode ? batchModeLabel[r.mode] ?? r.mode : 'BatchCompleted fehlt noch'}</dd></>)}
											<dt>Quelle</dt><dd className='mono'>{r.source}</dd>
											<dt>Use Case</dt><dd className='mono'>{r.useCase}</dd>
											<dt>Akteur</dt><dd className='mono'>{r.actor ?? '–'}</dd>
											<dt>Letztes Event</dt><dd>{when(r.lastEventAt)}</dd>
										</dl>
										{r.status === 'rejected' && (
											<>
												<h3 className='er-bad er-reasons-title'>Gründe der Ablehnung</h3>
												{r.reasons.length === 0 ? (
													<p className='er-muted'>Keine Gründe übermittelt.</p>
												) : (
													<ul className='er-reasons'>{r.reasons.map((reason, i) => <li key={i}>{reason}</li>)}</ul>
												)}
											</>
										)}
									</td>
								</tr>
							)}
						</Fragment>
					))}
				</tbody>
			</table>
		</>
	)
}

/** The events staged; a staging batch waits for its BatchCompleted, then for its check. */
function Staged({ batch }: { batch: Batch }) {
	if (batch.status !== 'staging') return <span>{num(batch.staged)}</span>
	return (
		<span>
			{num(batch.staged)} <span className='er-muted'>{batch.mode ? 'vollständig, wird geprüft' : 'gesammelt, wartet auf BatchCompleted'}</span>
		</span>
	)
}
