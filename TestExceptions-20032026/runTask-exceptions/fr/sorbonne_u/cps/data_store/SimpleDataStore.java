package fr.sorbonne_u.cps.data_store;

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

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.tasks_management.connection.AbnormalTerminationNotificationOutboundPort;
import fr.sorbonne_u.components.tasks_management.interfaces.AbnormalTerminationNotificationCI;
import fr.sorbonne_u.cps.data_store.connection.SimpleDataStoreInboundPort;
import fr.sorbonne_u.cps.data_store.exceptions.NullKeyException;
import fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI;
import fr.sorbonne_u.exceptions.PostconditionException;
import fr.sorbonne_u.exceptions.PreconditionException;

import java.io.Serializable;
import java.util.HashMap;

// -----------------------------------------------------------------------------
/**
 * The class <code>SimpleDataStore</code> implements a very simple data store
 * component.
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
// -----------------------------------------------------------------------------
@OfferedInterfaces(offered = {SimpleDataStoreCI.class})
@RequiredInterfaces(required = { AbnormalTerminationNotificationCI.class })
// -----------------------------------------------------------------------------
public class			SimpleDataStore
extends		AbstractComponent
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	/** URI used to create the inbound port offering the component interface
	 *  {@code SimpleDataStoreCI}.											*/
	public static final String	STANDARD_INBOUND_PORT_URI =
											"simple-data-store-in-port-uri";
	/** number of threads in the standard threads pool; 1 to be able to run
	 *  the incoming service calls.											*/
	public static final int	NB_THREADS = 1;

	/** inbound port offering the component interface
	 *  {@code SimpleDataStoreCI}.											*/
	protected final SimpleDataStoreInboundPort		inPort;
	/** outbound port through which the abnormal termination of
	 *  asynchronous calls will be made.									*/
	protected final AbnormalTerminationNotificationOutboundPort	notificationPort;

	/** map in which the key/value pairs are stored.						*/
	protected final HashMap<String, Serializable>	store;

	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	/**
	 * create a simple data store component with an inbound port offering the
	 * component interface {@code SimpleDataStoreCI} which URI is
	 * {@code STANDARD_INBOUND_PORT_URI}.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code findInboundPortURIsFromInterface(SimpleDataStoreCI.class)[0].equals(STANDARD_INBOUND_PORT_URI)}
	 * </pre>
	 * 
	 * @throws Exception <i>to do</i>.
	 */
	protected			SimpleDataStore() throws Exception
	{
		super(NB_THREADS, 0);

		this.notificationPort =
				new AbnormalTerminationNotificationOutboundPort(this);
		this.notificationPort.publishPort();
		this.inPort =
				new SimpleDataStoreInboundPort(
						STANDARD_INBOUND_PORT_URI,
						this,
						notificationPort);
		this.inPort.publishPort();
		this.store = new HashMap<>();

		assert	findInboundPortURIsFromInterface(SimpleDataStoreCI.class)[0].
											equals(STANDARD_INBOUND_PORT_URI) :
				new PostconditionException(
						"findInboundPortURIsFromInterface("
						+ "SimpleDataStoreCI.class)[0].equals("
						+ "STANDARD_INBOUND_PORT_URI)");
	}

	// -------------------------------------------------------------------------
	// Life-cycle methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.components.AbstractComponent#finalise()
	 */
	@Override
	public synchronized void	finalise() throws Exception
	{
		if (this.notificationPort.connected()) {
			this.doPortDisconnection(this.notificationPort.getPortURI());
		}
		super.finalise();
	}

	/**
	 * @see fr.sorbonne_u.components.AbstractComponent#shutdown()
	 */
	@Override
	public synchronized void	shutdown() throws ComponentShutdownException
	{
		try {
			this.inPort.unpublishPort();
			this.notificationPort.unpublishPort();
		} catch (Exception e) {
			throw new ComponentShutdownException(e) ;
		}
		
		super.shutdown();
	}

	// -------------------------------------------------------------------------
	// Methods
	// -------------------------------------------------------------------------

	/**
	 * store {@code data} associated to {@code key} in the store.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key					a key to which {@code data} will be associated in the store.
	 * @param data					the piece of data to be stored in the store.
	 * @return						the value previously associated with {@code key} or {@code null} if no one exist.
	 * @throws NullKeyException		if {@code key} is {@code null}.
	 */
	public Serializable	putData(String key, Serializable data)
	throws	NullKeyException
	{
		if (key == null) {
			throw new NullKeyException();
		}
		return this.store.put(key, data);
	}

	/**
	 * return the value associated with {@code key} in the store or
	 * {@code null} if no data is associated with this key.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code key != null}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key				a key possibly associated with a data in the store.
	 * @return					the value associated with {@code key} in the store or {@code null} if no data is associated with this key.
	 * @throws AssertionError	<i>to do</i>.
	 */
	public Serializable	get(String key)
	throws	AssertionError
	{
		assert	key != null : new PreconditionException("key != null");
		return this.store.get(key);
	}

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
	 * @param key				key for which the key/value pair must be removed from the store.
	 * @return					the value that was associated to {@code key}, or {@code null} if none was.
	 * @throws AssertionError	<i>to do</i>.
	 */
	public Serializable	remove(String key)
	throws	AssertionError
	{
		assert	key != null : new PreconditionException("key != null");
		return this.store.remove(key);
	}
}
// -----------------------------------------------------------------------------
