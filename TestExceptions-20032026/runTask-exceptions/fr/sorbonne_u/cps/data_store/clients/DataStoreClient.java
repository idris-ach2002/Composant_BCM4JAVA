package fr.sorbonne_u.cps.data_store.clients;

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
import fr.sorbonne_u.components.exceptions.BCMRuntimeException;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.exceptions.ComponentStartException;
import fr.sorbonne_u.components.interfaces.OfferedCI;
import fr.sorbonne_u.components.tasks_management.connection.AbnormalTerminationNotificationInboundPort;
import fr.sorbonne_u.components.tasks_management.interfaces.AbnormalTerminationNotificationCI;
import fr.sorbonne_u.components.tasks_management.interfaces.AbnormalTerminationNotificationImplI;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.data_store.SimpleDataStore;
import fr.sorbonne_u.cps.data_store.connection.SimpleDataStoreConnector;
import fr.sorbonne_u.cps.data_store.connection.SimpleDataStoreOutboundPort;
import fr.sorbonne_u.cps.data_store.interfaces.SimpleDataStoreCI;
import fr.sorbonne_u.exceptions.PreconditionException;
import fr.sorbonne_u.utils.aclocks.ClocksServer;
import java.io.Serializable;

// -----------------------------------------------------------------------------
/**
 * The class <code>DataStoreClient</code> implements a simple data store client
 * able to execute a test scenario.
 *
 * <p><strong>Description</strong></p>
 * 
 * <p>
 * This version of the simple data store example illustrates the use of the
 * abnormal termination protocol of BCM4Java. When a service is called on a
 * server component in the asynchronous mode, the usual Java exception handling
 * does not cater for the propagation of exceptions outside the dynamic scope
 * of the called server code. This is normal because as the caller continue its
 * own execution without waiting for the result of the asynchronous call, itself
 * escapes the dynamic scope of this call, hence cannot provide the usual catch
 * clauses for the potentially thrown exceptions.
 * </p>
 * <p>
 * BCM4java leverages the Java uncaught exception handler protocol to provide
 * a notification protocol based on the {@code AbnormalTerminationNotificationCI}.
 * This protocol requires the following actions from the programmer:
 * </p>
 * <ol>
 * <li>in the inbound port, set the call information in the thread executing
 *   the call on the thread that executes the called code;</li>
 * <li>in the client component, offer the component interface
 *   {@code AbnormalTerminationNotificationCI} and its accompanying inbound
 *   port;</li>
 * <li>implement the Java interface
 *   {@code AbnormalTerminationNotificationImplI}, this interface asking
 *   to implement the method {@code notifyAbnormalTermination} which
 *   receives as parameters:
 *   <ul>
 *   <li>the server-side offered interface through which the call was made;</li>
 *   <li>the URI of the server-side inbound port through which the call was
 *     made;</li>
 *   <li>the name of the service that was called;</li>
 *   <li>the actual parameters that were passed to the service;</li>
 *   <li>the throwable that was thrown by the called code.</li>
 *   </ul>
 * </li>
 * </ol>
 * <p>
 * The implementation of the method {@code notifyAbnormalTermination} becomes
 * the asynchronous exception handler. One way to implement this handler is to
 * rethrow the exception in a try/catch that catches independently the possibly
 * thrown exceptions in order to call a specific exception handler for each
 * case.
 * </p>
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
@RequiredInterfaces(required = {SimpleDataStoreCI.class})
@OfferedInterfaces(offered = { AbnormalTerminationNotificationCI.class })
// -----------------------------------------------------------------------------
public class			DataStoreClient
extends		AbstractComponent
implements	AbnormalTerminationNotificationImplI
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	/** number of threads in the standard threads pool; 1 to be able to run
	 *  the execute method.													*/
	public static final int					NB_THREADS = 1;
	/** number of threads in the schedulable threads pool; 1 is enough to
	 *  run the test scenario actions.										*/
	public static final int					NB_SCHEDULABLE_THREADS = 1;

	/** when tracing, x coordinate of the window relative position.			*/
	public static int						X_RELATIVE_POSITION = 0;
	/** when tracing, y coordinate of the window relative position.			*/
	public static int						Y_RELATIVE_POSITION = 1;

	/** the test scenario to be executed by this component.					*/
	protected final TestScenario			testScenario;
	/** outbound port connected to the simple data store component.			*/
	protected SimpleDataStoreOutboundPort	outPort;

	protected final AbnormalTerminationNotificationInboundPort
											notificationInboundPort;

	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	/**
	 * create a simple data store client with the given test scenario.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code testScenario != null && testScenario.entityAppearsIn(getReflectionInboundPortURI())}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	URI of the reflection inbound port to be created in this component.
	 * @param testScenario				test scenario in which this component participate.
	 * @throws Exception 				<i>to do</i>.
	 */
	protected			DataStoreClient(
		String reflectionInboundPortURI,
		TestScenario testScenario
		) throws Exception
	{
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);

		// Preconditions checking
		assert	testScenario != null && testScenario.entityAppearsIn(
												getReflectionInboundPortURI()) :
				new PreconditionException(
						"testScenario != null && testScenario.entityAppearsIn("
						+ "getReflectionInboundPortURI())");

		this.testScenario = testScenario;

		this.notificationInboundPort =
				new AbnormalTerminationNotificationInboundPort(this);
		this.notificationInboundPort.publishPort();

		// activate the tracing facility for this component
		this.tracer.get().setTitle("Client " + getReflectionInboundPortURI());
		this.tracer.get().setRelativePosition(X_RELATIVE_POSITION,
											  Y_RELATIVE_POSITION);
		this.toggleTracing();
	}

	// -------------------------------------------------------------------------
	// Life-cycle methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.components.AbstractComponent#start()
	 */
	@Override
	public synchronized void	start() throws ComponentStartException
	{
		super.start();

		try {
			// create, publish and connect the outbound port to the simple
			// data store component
			this.outPort = new SimpleDataStoreOutboundPort(this);
			this.outPort.publishPort();
			this.doPortConnection(
					this.outPort.getPortURI(),
					SimpleDataStore.STANDARD_INBOUND_PORT_URI,
					SimpleDataStoreConnector.class.getCanonicalName());
		} catch (Exception e) {
			throw new ComponentStartException(e) ;
		}
	}

	/**
	 * @see fr.sorbonne_u.components.AbstractComponent#execute()
	 */
	@Override
	public void			execute() throws Exception
	{
		// initialise the clock with the given URI, retrieving it from the
		// clock server; this must be done by the component before running the 
		// test scenario
		this.initialiseClock(
				ClocksServer.STANDARD_INBOUNDPORT_URI,
				this.testScenario.getClockURI());
		// make the component execute its actions in the test scenario, a
		// capability that is defined in AbstractComponent
		this.executeTestScenario(this.testScenario);
	}

	/**
	 * @see fr.sorbonne_u.components.AbstractComponent#finalise()
	 */
	@Override
	public synchronized void	finalise() throws Exception
	{
		// disconnect the outbound port, as usual
		this.doPortDisconnection(this.outPort.getPortURI());
		
		super.finalise();
	}

	/**
	 * @see fr.sorbonne_u.components.AbstractComponent#shutdown()
	 */
	@Override
	public synchronized void	shutdown() throws ComponentShutdownException
	{
		try {
			// unpublish the outbound port, as usual
			this.outPort.unpublishPort();
			this.notificationInboundPort.unpublishPort();
		} catch (Exception e) {
			throw new ComponentShutdownException(e) ;
		}
		
		super.shutdown();
	}

	// -------------------------------------------------------------------------
	// Test-only methods
	// -------------------------------------------------------------------------

	// first alternative to construct test scenario: provide an access to the
	// internal data that can be used to perform all of the required test
	// actions; here, the outbound port is necessary and suffient

	/**
	 * return true if the outbound port is currently connected to the simple data store.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return						true if the outbound port is currently connected to the simple data store.
	 * @throws BCMRuntimeException	if the outbound port towards the data store has not been initialised or is not connected.
	 */
	protected boolean	outPortConnected()
	{
		try {
			return this.outPort != null && this.outPort.connected();
		} catch (Exception e) {
			throw new BCMRuntimeException(e) ;
		}
	}

	/**
	 * return the outbound port connected to the simple data store component.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code outPortConnected()}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return					the outbound port connected to the simple data store component.
	 * @throws AssertionError	if the precondition is violated.
	 */
	protected SimpleDataStoreCI	getOutPort()
	{
		assert	outPortConnected() :
				new PreconditionException("outPortConnected()");

		return this.outPort;
	}

	// second alternative to construct test scenario: provide built-in actions
	// that only requires to be called in the test scenario actions
	
	/**
	 * execute a put action for this component.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key			key in the key/value pair to be added.
	 * @param value			value in the key/value pair to be added.
	 * @return				the previous value associated with {@code key} in the data store or {@code null} if the {@code key} did not appear in the store.
	 * @throws Exception	<i>to do</i>.
	 */
	protected Serializable	putTestAction(String key, Serializable value)
	throws Exception
	{
		this.traceMessage("puts " + key + " with value " + value + "\n");
		return this.outPort.put(key, value);
	}
	
	/**
	 * execute an asynchronous put action for this component.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key			key in the key/value pair to be added.
	 * @param value			value in the key/value pair to be added.
	 * @throws Exception	<i>to do</i>.
	 */
	protected void			asyncPutTestAction(String key, Serializable value)
	throws Exception
	{
		this.traceMessage("asynchronously puts " + key + " with value " + value
						  + "\n");
		this.outPort.asyncPut(key, value, this.notificationInboundPort.getPortURI());
	}

	/**
	 * execute a gett- action for this component.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key			key which associated value must be retrieved.
	 * @return				the value associated with {@code key} or {@code null if none was.}
	 * @throws Exception	<i>to do</i>.
	 */
	protected Serializable	getTestAction(String key) throws Exception
	{
		String mes = "gets for key " + key;
		Serializable ret = this.outPort.get(key);
		this.traceMessage(mes + " returns value " + ret + "\n");
		return ret;
	}

	/**
	 * execute a remove action for this component.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key			key which key/value pair must be removed.
	 * @return				the value previously associated with {@code key} or {@code null if none was.}
	 * @throws Exception	<i>to do</i>.
	 */
	protected Serializable	removeTestAction(String key) throws Exception
	{
		String mes = "removes for key = " + key;
		Serializable ret = this.outPort.remove(key);
		this.traceMessage(mes + " returns value " + ret + "\n");
		return ret;
	}

	/**
	 * execute an asynchronous remove action for this component.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key			key which key/value pair must be removed.
	 * @throws Exception	<i>to do</i>.
	 */
	protected void		asyncRemoveTestAction(String key) throws Exception
	{
		this.traceMessage(
				"asynchronously removes the pair with key " + key + "\n");
		this.outPort.asyncRemove(key, this.notificationInboundPort.getPortURI());
	}

	/**
	 * @see fr.sorbonne_u.components.tasks_management.interfaces.AbnormalTerminationNotificationImplI#notifyAbnormalTermination(java.lang.Class, java.lang.String, java.lang.String, java.io.Serializable[], java.lang.Throwable)
	 */
	@Override
	public void			notifyAbnormalTermination(
		Class<? extends OfferedCI> offeredInterface,
		String inboundPortURI,
		String serviceName,
		Serializable[] actualParameters,
		Throwable t
		) throws Exception
	{
		StringBuffer sb =
				new StringBuffer("DataStoreClient::notifyAbnormalTermination ");
		sb.append(serviceName);
		sb.append("(");
		for (int i = 0 ; i < actualParameters.length ; i++) {
			sb.append(actualParameters[i]);
			if (i < actualParameters.length - 1) {
				sb.append(", ");
			}
		}
		sb.append(") call abnormally terminated with throwable ");
		sb.append(t.toString());
		sb.append(".");
		System.err.println(sb.toString());
	}
}
// -----------------------------------------------------------------------------
