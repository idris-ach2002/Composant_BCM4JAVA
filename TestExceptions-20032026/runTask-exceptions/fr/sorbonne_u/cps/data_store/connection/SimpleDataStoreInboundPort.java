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
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.RejectedExecutionException;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.exceptions.BCMRuntimeException;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.components.tasks_management.BCM4JavaComponentThread;
import fr.sorbonne_u.components.tasks_management.connection.AbnormalTerminationNotificationOutboundPort;
import fr.sorbonne_u.cps.data_store.SimpleDataStore;
import fr.sorbonne_u.cps.data_store.exceptions.NullKeyException;
import fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI;
import fr.sorbonne_u.utils.URIGenerator;

// -----------------------------------------------------------------------------
/**
 * The class <code>SimpleDataStoreInboundPort</code> implements an inbound port
 * offering the component interface {@code SimpleDataStoreCI} for a component
 * of type {@code SimpleDataStore}.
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
public class			SimpleDataStoreInboundPort
extends		AbstractInboundPort
implements	SimpleDataStoreCI
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	private static final long serialVersionUID = 1L;

	protected final AbnormalTerminationNotificationOutboundPort	notificationPort;

	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	/**
	 * create an inbound port.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code owner != null}
	 * pre	{@code notificationPort != null && !notificationPort.isEmpty()}
	 * post	{@code !isDestroyed()}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code getImplementedInterface().equals(SimpleDataStoreCI.class)}
	 * post	{@code owner.isPortExisting(getPortURI())}
	 * </pre>
	 *
	 * @param owner				component that owns this port.
	 * @param notificationPort	outport port requiring the component interface {@code AbnormalTerminationNotificationCI}.
	 * @throws Exception		<i>to do</i>.
	 */
	public				SimpleDataStoreInboundPort(
		SimpleDataStore owner,
		AbnormalTerminationNotificationOutboundPort	notificationPort
		) throws Exception
	{
		this(URIGenerator.generateURIwithPrefix(
									SimpleDataStoreCI.class.getSimpleName()),
			 owner, notificationPort);
	}

	/**
	 * create an inbound port.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * pre	{@code owner != null}
	 * pre	{@code !owner.isPortExisting(uri)}
	 * pre	{@code notificationPort != null && !notificationPort.isEmpty()}
	 * post	{@code !isDestroyed()}
	 * post	{@code getPortURI().equals(uri)}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code getImplementedInterface().equals(SimpleDataStoreCI.class)}
	 * post	{@code owner.isPortExisting(uri)}
	 * </pre>
	 *
	 * @param uri				unique identifier of the port.
	 * @param owner				component that owns this port.
	 * @param notificationPort	outport port requiring the component interface {@code AbnormalTerminationNotificationCI}.
	 * @throws Exception		<i>to do</i>.
	 */
	public				SimpleDataStoreInboundPort(
		String uri,
		SimpleDataStore owner,
		AbnormalTerminationNotificationOutboundPort	notificationPort
		) throws Exception
	{
		super(uri, SimpleDataStoreCI.class, owner);

		this.notificationPort = notificationPort;
	}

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
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
	{
		// TODO: change getOwner not to throw Exception
		ComponentI myOwner = null;
		try {
			myOwner = this.getOwner();
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		try {
			return myOwner.handleRequest(
							o -> ((SimpleDataStore)o).putData(key, data));
		} catch(ExecutionException e) {
			Throwable t = e.getCause();
			if (t instanceof NullKeyException) {
				throw (NullKeyException)t;
			} if (t instanceof AssertionError) {
				throw (AssertionError)t;
			} else {
				throw e;
			}
		}
	}

	@Override
	public void			asyncPut(
		String key,
		Serializable data,
		String notificationInboundPortURI
		) throws	NullPointerException,		// reminder (run time), from runTask
					RejectedExecutionException	// reminder (run time), from runTask
	{
		// TODO: change getOwner and getPortURI not to throw Exception
		try {
			final ComponentI myOwner = this.getOwner();
			final String portURI = this.getPortURI();
			myOwner.runTask(
				o -> { try {
							((BCM4JavaComponentThread)Thread.currentThread()).
									setServiceInvocationInfo(
											notificationPort,
											notificationInboundPortURI,
											SimpleDataStoreCI.class,
											portURI,
											"asyncPut",
											new Serializable[]{key, data});;
							((SimpleDataStore)o).putData(key, data);
					   } catch (NullKeyException e) {
						   // put the thrown exception in a BCMRuntimeException
						   // and the uncaught exception handler will strip out
						   // the BCMRuntimeException to notify its cause
							throw new BCMRuntimeException(e) ;
					   }
				});
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI#get(java.lang.String)
	 */
	@Override
	public Serializable	get(String key)
	throws	AssertionError,				// reminder (error), from service or handleRequest
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
	{
		// TODO: change getOwner not to throw Exception
		ComponentI myOwner = null;
		try {
			myOwner = this.getOwner();
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		try {
			return myOwner.handleRequest(o -> ((SimpleDataStore)o).get(key));
		} catch(ExecutionException e) {
			Throwable t = e.getCause();
			if (t instanceof AssertionError) {
				throw (AssertionError)t;
			} else {
				throw e;
			}
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI#remove(java.lang.String)
	 */
	@Override
	public Serializable	remove(String key)
	throws	AssertionError,				// reminder (error), from service or handleRequest
			NullPointerException,		// reminder (run time), from handleRequest
			RejectedExecutionException,	// reminder (run time), from handleRequest
			CancellationException,		// reminder (run time), from handleRequest
			InterruptedException,		// mandatory, from handleRequest
			ExecutionException			// mandatory, from handleRequest
	{
		// TODO: change getOwner not to throw Exception
		ComponentI myOwner = null;
		try {
			myOwner = this.getOwner();
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		try {
			return myOwner.handleRequest(o -> ((SimpleDataStore)o).remove(key));
		} catch(ExecutionException e) {
			Throwable t = e.getCause();
			if (t instanceof AssertionError) {
				throw (AssertionError)t;
			} else {
				throw e;
			}
		}
	}

	/**
	 * @see fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI#asyncRemove(java.lang.String, java.lang.String)
	 */
	@Override
	public void			asyncRemove(
		String key,
		String notificationInboundPortURI
		) throws	NullPointerException,		// reminder (run time), from runTask
					RejectedExecutionException	// reminder (run time), from runTask
	{
		// TODO: change getOwner and getPortURI not to throw Exception
		try {
			final ComponentI myOwner = this.getOwner();
			final String portURI = this.getPortURI();
			myOwner.runTask(
				o -> {	((BCM4JavaComponentThread)Thread.currentThread()).
									setServiceInvocationInfo(
											notificationPort,
											notificationInboundPortURI,
											SimpleDataStoreCI.class,
											portURI,
											"asyncRemove",
											new Serializable[]{key});;
						((SimpleDataStore)o).remove(key);
				});
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}
}
// -----------------------------------------------------------------------------
