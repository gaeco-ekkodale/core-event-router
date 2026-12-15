// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

import { useAuth } from 'react-oidc-context'
import { Route, Routes } from 'react-router-dom'
import DebugPage from './DebugPage'
import './debug.css'

/**
 * The module exposed to the PluginHost. Router and auth come from the host, or from StandaloneApp
 * when run on its own.
 */
export default function App() {
	const auth = useAuth()
	return (
		<Routes>
			<Route path='/*' element={<DebugPage token={auth.user?.access_token} />} />
		</Routes>
	)
}
