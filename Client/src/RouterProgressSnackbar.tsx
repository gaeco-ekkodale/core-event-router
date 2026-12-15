// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

import { useMemo } from 'react'
import { short } from './common'
import ProgressSnackbar from './progress/ProgressSnackbar'
import { formatCount, GERMAN_PROGRESS_TEXTS, type ProgressActivity } from './progress/progressBoard'
import { type ProjectionProgress, type RouterProgress, type BatchProgress, useRouterProgress } from './routerProgress'

const count = (value: number) => formatCount(value, 'de-DE')

/** The router's projections, by their stream. */
const PROJECTIONS: Record<string, { name: string; done: string }> = {
	guidelines: { name: 'Guidelines', done: 'Guidelines gelesen' },
	accessRights: { name: 'Zugriffsrechte', done: 'Zugriffsrechte gelesen' },
	useCases: { name: 'Use Cases', done: 'Use Cases gelesen' },
	ontologies: { name: 'Ontologien', done: 'Ontologien gelesen' },
}

const isBusy = (stream: ProjectionProgress) => stream.pending > 0 || stream.batchOpen || stream.rereading || stream.retrying

const projection = (stream: ProjectionProgress): ProgressActivity => {
	const { name, done } = PROJECTIONS[stream.source] ?? { name: stream.source, done: `${stream.source} gelesen` }
	// `applied` is a read position, no count: the snackbar counts from where the catch-up began.
	const read = { left: stream.pending, position: stream.applied }
	if (stream.retrying)
		return {
			id: stream.source,
			kind: 'consume',
			title: `${name} lesen hängt`,
			detail: 'Wird wiederholt',
			error: true,
			...read,
		}
	return {
		id: stream.source,
		kind: 'consume',
		title: stream.rereading ? `${name} werden neu gelesen` : `${name} werden gelesen`,
		detail: stream.batchOpen ? `Batch offen: ${count(stream.batchEvents)} Events` : undefined,
		doneTitle: done,
		...read,
	}
}

/** Why the router waits: the projections behind or rebuilding, as `ProjectionRules.IsReady` checks them. */
const waiting = (streams: ProjectionProgress[]): ProgressActivity => {
	const behind = streams
		.filter(isBusy)
		.map((stream) => `${PROJECTIONS[stream.source]?.name ?? stream.source}${stream.rereading ? ' (wird neu aufgebaut)' : ''}`)
	return {
		id: 'waiting',
		kind: 'process',
		title: behind.length > 0 ? `Wartet auf Regeln: ${behind.join(', ')}` : 'Wartet auf Regeln',
		detail: 'Eingänge pausiert; fertige Batches bleiben gestagt',
		doneTitle: 'Regeln bereit',
	}
}

const batchName = (batch: BatchProgress) => `Batch ${short(batch.batchId, 13)} von ${batch.module}`

/** A batch in progress, or `undefined` once it is applied: the board then shows it as done. */
const batchActivity = (batch: BatchProgress): ProgressActivity | undefined => {
	const name = batchName(batch)
	const base = {
		id: `batch:${batch.module}/${batch.batchId}`,
		doneTitle: `${name} gespeichert`,
		done: batch.done,
		total: batch.total ?? undefined,
	}
	switch (batch.step) {
		case 'staging':
			return { ...base, kind: 'consume', title: `${name} wird gesammelt`, detail: 'Wartet auf BatchCompleted' }
		case 'checking':
			return { ...base, kind: 'process', title: `${name} wird geprüft` }
		case 'applying':
			return { ...base, kind: 'process', title: `${name} wird erneut angewendet`, detail: 'War beim Senden; ohne neue Prüfung' }
		case 'sending':
			return { ...base, kind: 'send', title: `${name} wird gesendet` }
		case 'saving':
			return { ...base, kind: 'send', title: `${name} wird gespeichert`, done: undefined, total: undefined }
		case 'rejected':
			return { ...base, kind: 'process', title: `${name} abgelehnt`, detail: 'Gründe unter „Batches“', error: true, done: undefined, total: undefined }
		case 'failed':
			return { ...base, kind: 'process', title: `${name}: Schritt fehlgeschlagen`, detail: 'Wird wiederholt', error: true, done: undefined, total: undefined }
		case 'applied':
			return undefined
	}
}

const DELETION_STEPS = {
	clearing: 'Knoten, Relationen und Batches werden entfernt',
	sending: 'Tombstones werden gesendet',
	deletingTopic: 'Stand-Topic wird gelöscht',
}

/** The lines of the snackbar from the router's own progress hub. */
export const routerActivities = (progress: RouterProgress | undefined, useCaseName: (id: string) => string): ProgressActivity[] => {
	if (!progress) return []
	const activities: ProgressActivity[] = []
	if (progress.retrying)
		activities.push({
			id: 'retrying',
			kind: 'process',
			title: 'Ein Schritt des Routers ist fehlgeschlagen',
			detail: 'Wird mit wachsender Pause wiederholt; der Fehler steht in der Übersicht',
			error: true,
		})
	if (progress.phase === 'WaitingForProjections') activities.push(waiting(progress.streams))
	for (const stream of progress.streams) if (isBusy(stream)) activities.push(projection(stream))
	for (const batch of progress.batches) {
		const activity = batchActivity(batch)
		if (activity) activities.push(activity)
	}
	if (progress.deletion) {
		const { useCase, step, tombstones } = progress.deletion
		activities.push({
			id: `deletion:${useCase}`,
			kind: step === 'sending' ? 'send' : 'process',
			title: `Use Case ${useCaseName(useCase)} wird gelöscht`,
			detail: step === 'sending' ? `${count(tombstones)} ${DELETION_STEPS.sending}` : DELETION_STEPS[step],
			doneTitle: `Use Case ${useCaseName(useCase)} gelöscht`,
		})
	}
	return activities
}

/** The router's progress at the bottom of the debug UI, on every tab. */
export default function RouterProgressSnackbar({ useCaseName }: { useCaseName: (id: string) => string }) {
	const progress = useRouterProgress()
	const activities = useMemo(() => routerActivities(progress, useCaseName), [progress, useCaseName])
	return (
		<div className='er-progress'>
			<ProgressSnackbar activities={activities} texts={GERMAN_PROGRESS_TEXTS} locale='de-DE' />
		</div>
	)
}
