package fr.sorbonne_u.cps.data_store.connection;

// Copyright Jacques Malenfant, Sorbonne Universite.
// Jacques.Malenfant@lip6.fr
//
// This software is a computer program whose purpose is to provide a
// basic component programming model to program with components
// distributed applications in the Java programming language.
//
// This software is governed by the CeCILL-C license under French law and
// abiding by the rules of distribution of free software.  You can use,
// modify and/ or redistribute the software under the terms of the
// CeCILL-C license as circulated by CEA, CNRS and INRIA at the following
// URL "http://www.cecill.info".
//
// As a counterpart to the access to the source code and  rights to copy,
// modify and redistribute granted by the license, users are provided only
// with a limited warranty  and the software's author,  the holder of the
// economic rights,  and the successive licensors  have only  limited
// liability. 
//
// In this respect, the user's attention is drawn to the risks associated
// with loading,  using,  modifying and/or developing or reproducing the
// software by the user in light of its specific status of free software,
// that may mean  that it is complicated to manipulate,  and  that  also
// therefore means  that it is reserved for developers  and  experienced
// professionals having in-depth computer knowledge. Users are therefore
// encouraged to load and test the software's suitability as regards their
// requirements in conditions enabling the security of their systems and/or 
// data to be ensured and,  more generally, to use and operate it in the 
// same conditions as regards security. 
//
// The fact that you are presently reading this means that you have had
// knowledge of the CeCILL-C license and that you accept its terms.

import java.io.Serializable;
import java.rmi.RemoteException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import fr.sorbonne_u.components.connectors.AbstractConnector;
import fr.sorbonne_u.cps.data_store.exceptions.NullKeyException;
import fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI;

// -----------------------------------------------------------------------------
/**
 * The class <code>SimpleDataStoreConnector</code> implements a connector
 * requiring and offering the component interface {@code SimpleDataStoreCI}
 *
 * <p><strong>Description</strong></p>
 * 
 * <p><strong>Implementation Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p><strong>Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p>Created on : 2026-01-29</p>
 * 
 * @author	<a href="mailto:Jacques.Malenfant@lip6.fr">Jacques Malenfant</a>
 */
public class			SimpleDataStoreConnector
extends		AbstractConnector
implements	SimpleDataStoreCI
{
	// -------------------------------------------------------------------------
	// Methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI#put(java.lang.String, java.io.Serializable)
	 */
	@Override
	public Serializable	put(String key, Serializable data)
	throws	NullKeyException,			// mandatory, from service
			AssertionError,				// reminder (error), from handleRequest
			RemoteException,			// mandatory, from RMI
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
	{
		return ((SimpleDataStoreCI)this.offering).put(key, data);
	}

	/**
	 * @see fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI#asyncPut(java.lang.String, java.io.Serializable, java.lang.String)
	 */
	@Override
	public void			asyncPut(
		String key,
		Serializable data,
		String notificationInboundPortURI
		) throws	RemoteException,			// mandatory, from RMI
					NullPointerException,		// reminder (run time), from runTask
					RejectedExecutionException	// reminder (run time), from runTask

	{
		((SimpleDataStoreCI)this.offering).asyncPut(
										key, data, notificationInboundPortURI);
	}

	/**
	 * @see fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI#get(java.lang.String)
	 */
	@Override
	public Serializable	get(String key)
	throws	AssertionError,				// reminder (error), from handleRequest
			RemoteException,			// mandatory, from RMI
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
	{
		return ((SimpleDataStoreCI)this.offering).get(key);
	}

	/**
	 * @see fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI#remove(java.lang.String)
	 */
	@Override
	public Serializable	remove(String key)
	throws	AssertionError,				// reminder (error), from handleRequest
			RemoteException,			// mandatory, from RMI
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
	{
		return ((SimpleDataStoreCI)this.offering).remove(key);
	}

	/**
	 * @see fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI#asyncRemove(java.lang.String, java.lang.String)
	 */
	@Override
	public void			asyncRemove(
		String key,
		String notificationInboundPortURI
		) throws	RemoteException,			// mandatory, from RMI
					NullPointerException,		// reminder (run time), from runTask
					RejectedExecutionException	// reminder (run time), from runTask
	{
		((SimpleDataStoreCI)this.offering).asyncRemove(
											key, notificationInboundPortURI);
	}
}
// -----------------------------------------------------------------------------
