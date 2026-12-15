// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

import { HttpTransportType, HubConnectionBuilder, LogLevel } from '@microsoft/signalr'
import { useEffect, useState } from 'react'
import type { Phase } from './api'

/** Server method carrying the router's progress. */
const PROGRESS_CHANGED_EVENT = 'ProgressChanged'

/** One projection of the router, in the shape every gaeco service sends over its progress hub. */
export type ProjectionProgress = {
	/** `guidelines`, `accessRights`, `useCases` or `ontologies`. */
	source: string
	/** What is left to read; 0 when caught up. */
	pending: number
	/** The read position saved with the data; it changes whenever the projection applied something. */
	applied: number
	subjectId: string | null
	retrying: boolean
	/** True while the projection rebuilds from its topic; the router waits for it. */
	rereading: boolean
	/** Always 0 for the router: a rebuild swaps in what the topic holds. */
	unconfirmed: number
	/** Always false for the router: its projections read whole transactions. */
	batchOpen: boolean
	batchEvents: number
}

export type BatchStep = 'staging' | 'checking' | 'applying' | 'sending' | 'saving' | 'applied' | 'rejected' | 'failed'

/** A batch on its way through the router. */
export type BatchProgress = {
	module: string
	batchId: string
	useCase: string
	step: BatchStep
	/** Events staged or checked, or messages sent, depending on the step. */
	done: number
	total: number | null
}

/** The progress hub of the router (`/hubs/progress`). */
export type RouterProgress = {
	phase: Phase
	retrying: boolean
	streams: ProjectionProgress[]
	batches: BatchProgress[]
	/** The deleted use case being removed: `clearing`, `sending` its tombstones or `deletingTopic`. */
	deletion: { useCase: string; step: 'clearing' | 'sending' | 'deletingTopic'; tombstones: number } | null
}

/**
 * Follows the router's progress hub. The connection carries no token: the messages hold counts,
 * steps and IDs only. Without the hub the debug UI still works, it only shows no progress.
 */
export function useRouterProgress() {
	const [progress, setProgress] = useState<RouterProgress>()

	useEffect(() => {
		let abandoned = false
		// Web sockets only and without credentials, like the other services' progress hubs: the router
		// answers any origin with a wildcard, which a browser rejects with credentials.
		const connection = new HubConnectionBuilder()
			.withUrl(`${import.meta.env.VITE_API_URL}/hubs/progress`, { withCredentials: false, transport: HttpTransportType.WebSockets })
			.configureLogging(LogLevel.Warning)
			.withAutomaticReconnect()
			.build()
		connection.on(PROGRESS_CHANGED_EVENT, (next: RouterProgress) => setProgress(next))
		connection.start().catch((error) => {
			// Stopping a connection that is still starting rejects the start.
			if (!abandoned) console.error('Router progress unavailable:', error)
		})
		return () => {
			abandoned = true
			connection.stop().catch((error) => console.error('Failed to close the progress connection:', error))
		}
	}, [])

	return progress
}
