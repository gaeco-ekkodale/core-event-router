// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

/** What became of a batch, a single change or a skipped message (DecisionOutcome on the server). */
export type Outcome = 'Accepted' | 'Ignored' | 'Duplicate' | 'Rejected' | 'Conflict'
export const outcomes: Outcome[] = ['Accepted', 'Ignored', 'Duplicate', 'Rejected', 'Conflict']
export const outcomeLabel: Record<Outcome, string> = {
	Accepted: 'Angenommen',
	Ignored: 'Ohne Änderung',
	Duplicate: 'Doppelt',
	Rejected: 'Abgelehnt',
	Conflict: 'Mit Konflikt',
}

export interface Status {
	phase: string
	detail: string | null
	lastBatchAt: string | null
	lastError: string | null
	/**
	 * The router waits for every projection to catch up; `rebuilding`: it reads its topic again from the
	 * start; `applied`: the read position saved with its data.
	 */
	projections: { name: string; caughtUp: boolean; pending: number; applied: number; rebuilding: boolean }[]
	inboxes: { module: string; topic: string; partition: number; end: number; read: number; lag: number }[]
	counts: { module: string; outcome: Outcome; count: number }[]
	store: { nodes: number; relations: number; deactivatedClassifications: number }
	/** Batches by status, without single changes. */
	batchesStaging: number
	batchesApplied: number
	batchesRejected: number
	conflictsOpen: number
	/** Inbox messages of an event type the router does not know (or without `ce_type`). */
	skippedUnknown: number
	/** Inbox messages of a known type that could not be read (invalid JSON, a missing field). */
	skippedUnreadable: number
	/** The latest use cases the UseCase projection deleted, newest first, and what the router removed of each. */
	useCasesDeleted: DeletedUseCase[]
}

/** A deleted use case: `pending` until its data is removed, `cleared` until its state topic is deleted, then `done`. */
export interface DeletedUseCase {
	useCase: string
	status: 'pending' | 'cleared' | 'done'
	requestedAt: string
	doneAt: string | null
	nodes: number
	relations: number
	conflicts: number
	/** The batch keys its state topic got a tombstone for. */
	batches: number
	/** Staging batches closed as rejected. */
	rejectedBatches: number
	tombstones: number
	topicDeleted: boolean
}

export type BatchStatus = 'staging' | 'sending' | 'applied' | 'rejected'
export const batchStatuses: BatchStatus[] = ['staging', 'sending', 'applied', 'rejected']
export const batchStatusLabel: Record<BatchStatus, string> = {
	staging: 'sammelt',
	sending: 'wird gesendet',
	applied: 'angewendet',
	rejected: 'abgelehnt',
}

/** `Snapshot`: the source's complete state, what it leaves out is withdrawn. `Changes`: changes only. */
export type BatchMode = 'Snapshot' | 'Changes'
export const batchModes: BatchMode[] = ['Snapshot', 'Changes']
export const batchModeLabel: Record<BatchMode, string> = { Snapshot: 'Snapshot', Changes: 'Änderungen' }

/** GET /api/debug/batches: a batch of a module, staged until its `BatchCompleted`, or a single change. */
export interface Batch {
	/** For a single change its event id (`ce_id`). */
	batchId: string
	module: string
	/** The effective source: `{module}/{Source}`, or the module. */
	source: string
	useCase: string
	actor: string | null
	status: BatchStatus
	/** `Mode` from `BatchCompleted`; null until it has arrived. */
	mode: BatchMode | null
	staged: number
	startedAt: string
	lastEventAt: string | null
	closedAt: string | null
	nodes: number
	relations: number
	conflicts: number
	reasons: string[]
	/** A change without BatchId, processed at once. */
	single: boolean
}

export type ConflictStatus = 'open' | 'resolved' | 'superseded'
export const conflictStatuses: ConflictStatus[] = ['open', 'resolved', 'superseded']
export const conflictStatusLabel: Record<ConflictStatus, string> = {
	open: 'offen',
	resolved: 'gelöst',
	superseded: 'überholt',
}
export type ConflictKind = 'value' | 'archive' | 'relation'
export const conflictKindLabel: Record<ConflictKind, string> = { value: 'Wert', archive: 'Archiv', relation: 'Relation' }

/** One side of a conflict; fields that do not apply are null. */
export interface ConflictSide {
	/** For an archive `active`/`archived`, for a relation `asserted`/`withdrawn`/`removed` (by hand). */
	value: string | null
	/** The sender withdrew its value (`NodeDeleted`). */
	removed?: boolean | null
	source: string | null
	actor?: string | null
	version?: number | null
	batchId?: string | null
	eventId?: string | null
	at?: string | null
}

/**
 * A change the router did not apply because it met a newer one: a value against another source's newer
 * value, a change based on a stale version, or a node archived by hand. Kept in the router's database.
 */
export interface Conflict {
	id: string
	kind: ConflictKind
	/** The use case of the sender of the change. */
	useCase: string
	/** The module that sent the change. */
	app: string
	node: string
	/** For `value`. */
	property: string | null
	/** For `relation`: the relation from `node`. */
	predicate: string | null
	object: string | null
	status: ConflictStatus
	/** The version the change was based on (`BasedOn`), or without one the source's previous delivery. */
	base: ConflictSide | null
	/** What was in effect when the conflict was opened. */
	current: ConflictSide
	/** What the sender wanted. */
	other: ConflictSide
	/** The batch id or event id of the change. */
	causedBy: string
	createdAt: string
	closedAt: string | null
	/** The actor (a Keycloak `sub`, for a decision the admin's), or the source without one, that closed it. */
	closedBy: string | null
	/** For a decision in the router UI: the admin's name, shown instead of the `sub`. */
	closedByName?: string | null
	/** For a value: what was in effect when it was closed. */
	resolvedValue: string | null
}

/** Which side wins: what is in effect, what the sender wanted, or a value of your own (value conflicts only). */
export type ResolveChoice = 'current' | 'other' | 'value'
export interface ResolveRequest { choice: ResolveChoice; value?: string }

export interface SetBy { source: string; actor: string | null; at: string }
export interface Contribution { source: string; value: string | null; version: number; at: string; actor: string | null }
export interface NodeProperty {
	name: string
	value: string | null
	/** False when no value is left; a null value with hasValue is "explicitly empty". */
	hasValue: boolean
	lastChangedVersion: number
	setBy: SetBy | null
	contributions: Contribution[]
}
export type NodeStatus = 'Active' | 'Archived'
export const nodeStatusLabel: Record<NodeStatus, string> = { Active: 'aktiv', Archived: 'archiviert' }
export type ArchiveCause = 'Manual'
export const archiveCauseLabel: Record<ArchiveCause, string> = { Manual: 'manuell' }

/** GET /api/debug/nodes/{id}: a node with the provenance of every value. */
export interface NodeDetail {
	id: string
	/** The use case its first source delivered it through; empty when no source asserts it. */
	useCase: string
	classification: string
	version: number
	status: NodeStatus
	archived: { by: string; at: string; cause: ArchiveCause } | null
	existence: { source: string; since: string }[]
	properties: NodeProperty[]
	relations: { subject: string; predicate: string; object: string; sources: string[]; version: number }[]
	conflicts: Conflict[]
}

export interface Decision {
	at: string
	module: string
	topic: string | null
	offset: number
	eventType: string | null
	eventId: string | null
	useCase: string | null
	key: string | null
	outcome: Outcome
	reason: string | null
	published: number
	body: string
	/** Inbox events it covers: the events of a batch, otherwise one. */
	events: number
}

/** GET /api/debug/nodes: search hits. */
export interface RoutedNode {
	id: string
	/** The use case its first source delivered it through; empty when no source asserts it. Every use case that may read it sees it. */
	useCaseId: string
	classificationIdentifier: string
	propertiesJson: string
	updatedAt: string
	version: number
	status: NodeStatus
	relations: number
}

export interface UseCase { id: string; name: string }
export interface Classification { identifier: string; name: string | null; defined: boolean }

/** The inbox event types an app writes, in the order the send form offers them. */
export const inboxEventTypes = ['NodeUpserted', 'NodeDeleted', 'RelationUpserted', 'RelationDeleted', 'BatchCompleted'] as const
export type InboxEventType = (typeof inboxEventTypes)[number]

/**
 * POST /api/debug/send, as module `debug`. `body` holds the fields of the event type as on the wire
 * (PascalCase); the router adds UseCaseId, Source, Actor (`debug-ui`), BatchId and BasedOn unless the
 * body has them. `source` is the sub-source: the effective source is `debug/{source}`, or `debug`.
 * `eventId` is the `ce_id` header, a new one if omitted.
 */
export interface SendRequest {
	useCase: string
	eventType: InboxEventType
	body: Record<string, unknown>
	source?: string
	basedOn?: number
	batchId?: string
	actor?: string
	eventId?: string
}

/** What a batch row says became of a sent event or its batch. */
export type SendDecision = 'staging' | 'sending' | 'rejected' | 'conflict' | 'ignored' | 'accepted'
export const sendDecisionLabel: Record<SendDecision, string> = {
	staging: 'sammelt',
	sending: 'wird gesendet',
	rejected: 'abgelehnt',
	conflict: 'mit Konflikten angewendet',
	ignored: 'ohne Änderung',
	accepted: 'angewendet',
}

/** The router's decision as it recorded it in its database; there are no outcomes on Kafka. */
export interface SendResult {
	eventId: string
	batchId: string | null
	module: string
	eventType: InboxEventType
	/** The body as it went into the router. */
	sent: Record<string, unknown>
	/** Null when no batch row exists. */
	result: SendDecision | null
	/** The batch row: the batch, or the single change under its event id. */
	batch: Batch | null
	/** The open conflicts the event or its batch created. */
	conflicts: Conflict[]
}

export type Phase = 'Starting' | 'Bootstrapping' | 'WaitingForProjections' | 'Routing' | 'Retrying'
/**
 * `inbox` ekkodale.gaeco.graph.inbox.{module}, `state` ekkodale.gaeco.graph.public.{useCase}.current,
 * `package` ekkodale.gaeco.{app}.public.…, `other` anything else under ekkodale.gaeco.
 */
export type TopicKind = 'inbox' | 'state' | 'package' | 'other'

/**
 * GET /api/debug/flow: every gaeco topic with the app that writes it and the consumer groups that
 * read it, from samples of the broker every few seconds. Metadata only, never messages.
 */
export interface Flow {
	/** When the latest sample was taken. */
	at: string
	/** The rates span `samples` samples over `seconds`; none until there are two. */
	sampling: { samples: number; seconds: number; intervalSeconds: number; windowSeconds: number }
	router: {
		/** The router's app name, the writer of the state topics. */
		module: string
		phase: Phase
		detail: string | null
		perSecond: number
		lastBatch: { claims: number; ms: number; at: string } | null
		store: { nodes: number; relations: number; deactivatedClassifications: number }
		/** The projections the router waits for: behind or rebuilding; empty while it routes. */
		waiting?: FlowWaiting[]
	}
	topics: FlowTopic[]
	groups: FlowGroup[]
	/** Why the topics could not be listed at all. */
	topicsError: string | null
	/** Why the groups could not be listed at all. */
	groupsError: string | null
}

/** A projection the router waits for, with its group of the router that reads the projection's topic. */
export interface FlowWaiting {
	projection: 'usecase' | 'guideline' | 'access'
	group: string
	/** True while the projection rebuilds from its topic. */
	rebuilding: boolean
	pending: number
}

export interface FlowTopic {
	topic: string
	kind: TopicKind
	/** The app named in the topic; for the graph topics the router. */
	writer: string
	/** Written by the router. */
	own: boolean
	useCase: string | null
	/** The use case's name. */
	useCaseName: string | null
	/** For a state topic: its use case was deleted. The topic stays on the broker. */
	deleted: boolean
	partitions: number
	/** End offsets summed over the partitions. */
	end: number | null
	/** Messages per second. */
	writeRate: number | null
	cleanup: string | null
	/** Why `cleanup` is unknown, e.g. no right to describe the settings. */
	cleanupError: string | null
	/** Why the topic could not be described. */
	error: string | null
	/** For an inbox: what the router made of it. */
	inbox: {
		read: number
		lag: number
		perSecond: number
		lastAt: string | null
		outcomes: Partial<Record<Outcome, number>>
	} | null
	/** For a state topic: what the router sent since its start, by the module (or 'core-event-router') that caused it. */
	sent: {
		count: number
		perSecond: number
		lastAt: string | null
		origins: { from: string; count: number; perSecond: number }[]
	} | null
}

export interface FlowGroup {
	group: string
	/** The module by the group's name: its client id (`{client id}.…`). */
	app: string
	/** One of the router's groups. */
	own: boolean
	/** Null when the group could not be described. */
	state: string | null
	members: number | null
	clientIds: string[]
	/** Why the group could not be described, e.g. no right. */
	error: string | null
	topics: FlowRead[]
}

/** A group in one topic. Without committed offsets nothing of it can be measured. */
export interface FlowRead {
	topic: string
	committed: number | null
	lag: number | null
	/** Messages per second. */
	readRate: number | null
	/** Until it has caught up at its rate, less the write rate; 0 without lag, null when it does not gain. */
	catchUpSeconds: number | null
}

const failurePrefix: Record<number, string> = {
	404: 'Nicht gefunden',
	409: 'Nicht möglich',
	503: 'Router beschäftigt, bitte gleich noch einmal versuchen',
}

/** The error of a failed call; the server answers with a JSON string, a problem document or text. */
export function failure(status: number, text: string): Error {
	let message = text
	try {
		const parsed = JSON.parse(text)
		if (typeof parsed === 'string') message = parsed
		else if (parsed && typeof parsed === 'object') message = parsed.detail ?? parsed.title ?? text
	} catch {
		// Plain text.
	}
	const prefix = failurePrefix[status]
	return new Error(prefix ? `${prefix}: ${message}` : message)
}

/** Calls the router's debug API with the user's token; the API lets only admins in. */
export async function api<T>(token: string | undefined, path: string, init: RequestInit = {}): Promise<T> {
	const response = await fetch(`${import.meta.env.VITE_API_URL}/api/debug/${path}`, {
		...init,
		headers: {
			...(init.body ? { 'Content-Type': 'application/json' } : {}),
			...(token ? { Authorization: `Bearer ${token}` } : {}),
			...init.headers,
		},
	})
	if (response.status === 401 || response.status === 403)
		throw new Error('Keine Berechtigung: nur Admins des Event Routers.')
	if (!response.ok) throw failure(response.status, (await response.text()) || response.statusText)
	return (await response.json()) as T
}
