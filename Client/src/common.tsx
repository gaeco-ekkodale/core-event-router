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
import type { ReactNode } from 'react'
import { api } from './api'
import type { UseCase } from './api'

const integer = new Intl.NumberFormat('de-DE')
export const num = (value: number | null | undefined) => (value == null ? '–' : integer.format(value))
export const time = (value: string | null | undefined) => (value ? new Date(value).toLocaleTimeString() : '')
export const when = (value: string | null | undefined) =>
	value ? new Date(value).toLocaleString('de-DE', { dateStyle: 'short', timeStyle: 'medium' }) : '–'
export const short = (value: string | null | undefined, length = 60) =>
	!value ? '' : value.length > length ? `${value.slice(0, length)}…` : value
/** A property value; null is "explicitly empty". */
export const shown = (value: string | null | undefined) => (value == null ? '∅' : value === '' ? '""' : value)

/** Use cases for filters and to show names instead of ids. */
export function useUseCases(token: string | undefined) {
	const [useCases, setUseCases] = useState<UseCase[]>([])
	useEffect(() => {
		api<UseCase[]>(token, 'usecases').then(setUseCases).catch(() => undefined)
	}, [token])
	const name = useCallback((id: string) => useCases.find((u) => u.id === id)?.name ?? short(id, 13), [useCases])
	return { useCases, name }
}

/** Polls `load` every 2 s while `live` is on. */
export function usePoll(load: () => Promise<void> | void, live: boolean) {
	useEffect(() => {
		load()
		if (!live) return
		const timer = setInterval(load, 2000)
		return () => clearInterval(timer)
	}, [load, live])
}

export function UseCaseSelect({ useCases, value, onChange }: { useCases: UseCase[]; value: string; onChange: (id: string) => void }) {
	return (
		<select value={value} onChange={(e) => onChange(e.target.value)}>
			<option value=''>Alle Use Cases</option>
			{useCases.map((u) => <option key={u.id} value={u.id}>{u.name}</option>)}
			{value && !useCases.some((u) => u.id === value) && <option value={value}>{value}</option>}
		</select>
	)
}

/** A node id that opens the node view. */
export function NodeLink({ id, onOpen }: { id: string; onOpen: (id: string) => void }) {
	return (
		<button
			type='button'
			className='er-link mono'
			onClick={(e) => {
				e.stopPropagation()
				onOpen(id)
			}}
		>
			{id}
		</button>
	)
}

/** A status pill; `kind` picks the colour, in any case (`Accepted`, `applied`, …). */
export function Chip({ kind, children }: { kind: string; children: ReactNode }) {
	return <span className={`er-pill er-chip er-s-${kind.toLowerCase()}`}>{children}</span>
}
