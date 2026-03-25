package fr.sorbonne_u.cps.data_store.interfaces;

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

import fr.sorbonne_u.components.interfaces.OfferedCI;
import fr.sorbonne_u.components.interfaces.RequiredCI;
import fr.sorbonne_u.cps.data_store.exceptions.NullKeyException;
import java.io.Serializable;
import java.rmi.RemoteException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;

// -----------------------------------------------------------------------------
/**
 * The component interface <code>SimpleDataStoreCI</code> declares the
 * signatures of methods to be used with a very simple data store to store and
 * retrieve pieces of data.
 *
 * <p><strong>Description</strong></p>
 * 
 * <p>
 * In this example, I have tried to be as exhaustive as possible in the
 * declaration of thrown exceptions. Indeed, the declarations still use
 * exceptions high in the inheritance hierarchy and not all of the potential
 * baseline exceptions that can be thrown, which would be impossible for
 * errors and run time exceptions.
 * </p>
 * <p>
 * In an actual code, it would probably be preferable not to declare the
 * errors (like {@code AssertionError}) not to overwhelm programmers with
 * repetitive declarations. Those can be catered for by documentation, knowing
 * that they can be thrown for pre- and postconditions as well as invariant
 * violations by many methods in BCM4Java and in general so that programmers
 * who want to catch them can do so pro-actively.
 * </P>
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
public interface		SimpleDataStoreCI
extends		OfferedCI,
			RequiredCI
{
	// -------------------------------------------------------------------------
	// Signature and default methods
	// -------------------------------------------------------------------------

	/**
	 * store {@code data} associated to {@code key} in the store returning the
	 * value previously associated with {@code key} or {@code null} if no one
	 * exists.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key							a key to which {@code data} will be associated in the store.
	 * @param data							the piece of data to be stored in the data store.
	 * @return								the value previously associated with {@code key} or {@code null} if no one exists.
	 * @throws NullKeyException				when {@code key} is {@code null}.
	 * @throws AssertionError				when an assertion condition is violated.
	 * @throws RemoteException				when a problem occurs in the RMI call.
	 * @throws NullPointerException			when the task submitted to the component is {@code null}.
	 * @throws RejectedExecutionException	when the server-side component cannot execute the request.
	 * @throws CancellationException		when the service call is cancelled before getting its result.
	 * @throws InterruptedException			when an interruption occurs during the execution of the request.
	 * @throws ExecutionException			when an exception is raised during the execution of the service.
	 */
	public Serializable	put(String key, Serializable data)
	throws	NullKeyException,			// mandatory, from service
			AssertionError,				// reminder (error), from handleRequest
			RemoteException,			// mandatory, from RMI
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException;			// mandatory, from handleRequest

	/**
	 * asynchronously store {@code data} associated to {@code key} in the store.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key							a key to which {@code data} will be associated in the store.
	 * @param data							the piece of data to be stored in the store.
	 * @param notificationInboundPortURI	URI of an inbound port offering the component interface {@code AbnormalTerminationNotificationCI}.
	 * @throws RemoteException				when a problem occurs in the RMI call.
	 * @throws NullPointerException			when the task submitted to the component is {@code null}.
	 * @throws RejectedExecutionException	when the server-side component cannot execute the request.
	 */
	public void			asyncPut(
		String key,
		Serializable data,
		String notificationInboundPortURI
		) throws	RemoteException,			// mandatory, from RMI
					NullPointerException,		// reminder (run time), from runTask
					RejectedExecutionException;	// reminder (run time), from runTask

	/**
	 * return	the value associated with {@code key} in the store or
	 * {@code null} if no data is associated with this key.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code key != null}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key							a key possibly associated with a data in the store.
	 * @return								the value associated with {@code key} in the store or {@code null} if no data is associated with this key.
	 * @throws AssertionError				when an assertion condition is violated.
	 * @throws RemoteException				when a problem occurs in the RMI call.
	 * @throws NullPointerException			when the task submitted to the component is {@code null}.
	 * @throws RejectedExecutionException	when the server-side component cannot execute the request.
	 * @throws CancellationException		when the service call is cancelled before getting its result.
	 * @throws InterruptedException			when an interruption occurs during the execution of the request.
	 * @throws ExecutionException			when an exception is raised during the execution of the service.
	 */
	public Serializable	get(String key)
	throws	AssertionError,				// reminder (error), from handleRequest
			RemoteException,			// mandatory, from RMI
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException;			// mandatory, from handleRequest

	/**
	 * remove the {@code key}/value pair from the store, returning the value
	 * that was associated to {@code key}, or {@code null} if none was.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code key != null}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key							key for which the key/value pair must be removed from the store.
	 * @return								the value that was associated to {@code key}, or {@code null} if none was.
	 * @throws AssertionError				when an assertion condition is violated.
	 * @throws RemoteException				when a problem occurs in the RMI call.
	 * @throws NullPointerException			when the task submitted to the component is {@code null}.
	 * @throws RejectedExecutionException	when the server-side component cannot execute the request.
	 * @throws CancellationException		when the service call is cancelled before getting its result.
	 * @throws InterruptedException			when an interruption occurs during the execution of the request.
	 * @throws ExecutionException			when an exception is raised during the execution of the service.
	 */
	public Serializable	remove(String key)
	throws	AssertionError,				// reminder (error), from handleRequest
			RemoteException,			// mandatory, from RMI
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException;			// mandatory, from handleRequest

	/**
	 * asynchronously remove the {@code key}/value pair from the store.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code key != null}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key							key for which the key/value pair must be removed from the store.
	 * @param notificationInboundPortURI	URI of an inbound port offering the component interface {@code AbnormalTerminationNotificationCI}.
	 * @throws RemoteException				when a problem occurs in the RMI call.
	 * @throws NullPointerException			when the task submitted to the component is {@code null}.
	 * @throws RejectedExecutionException	when the server-side component cannot execute the request.
	 */
	public void			asyncRemove(
		String key,
		String notificationInboundPortURI
		) throws	RemoteException,			// mandatory, from RMI
					NullPointerException,		// reminder (run time), from runTask
					RejectedExecutionException;	// reminder (run time), from runTask
}
// -----------------------------------------------------------------------------
