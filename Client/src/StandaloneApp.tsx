// Copyright (c) 2025 Ekkodale GmbH. All rights reserved.
//
// This file is part of the gaeco platform system.
//
// Use of this file is governed by the terms of the license
// in LICENSE.md at the root of this repository.
// Unauthorized copying, modification, distribution, or use of this file,
// via any medium, is strictly prohibited except as expressly permitted
// under that license.

import { UserManager, WebStorageStateStore } from 'oidc-client-ts'
import { useEffect, useRef } from 'react'
import { AuthProvider, useAuth } from 'react-oidc-context'
import { BrowserRouter } from 'react-router-dom'
import App from './App'

/**
 * Runs the plugin on its own (npm run dev): supplies the login and the router the PluginHost
 * provides otherwise. Not exposed via module federation.
 */
const userManager = new UserManager({
	authority: import.meta.env.VITE_KEYCLOAK_AUTHORITY,
	client_id: import.meta.env.VITE_KEYCLOAK_CLIENT_ID,
	scope: 'groups openid profile email',
	redirect_uri: window.location.origin,
	post_logout_redirect_uri: window.location.origin,
	userStore: new WebStorageStateStore({ store: window.sessionStorage }),
})

function SignedIn() {
	const auth = useAuth()
	const tried = useRef(false)
	useEffect(() => {
		if (!(auth.isAuthenticated || auth.activeNavigator || auth.isLoading || tried.current)) {
			tried.current = true
			auth.signinRedirect()
		}
	}, [auth])
	return auth.isAuthenticated ? <App /> : <p style={{ padding: 20 }}>Anmeldung …</p>
}

export default function StandaloneApp() {
	return (
		<AuthProvider userManager={userManager} onSigninCallback={() => window.history.replaceState({}, document.title, window.location.pathname)}>
			<BrowserRouter>
				<SignedIn />
			</BrowserRouter>
		</AuthProvider>
	)
}
