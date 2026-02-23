package fr.sorbonne_u.cps.data_store.clients;

import java.io.Serializable;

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
import fr.sorbonne_u.components.annotations.RequiredInterfaces;
import fr.sorbonne_u.components.exceptions.BCMRuntimeException;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.exceptions.ComponentStartException;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.data_store.SimpleDataStore;
import fr.sorbonne_u.cps.data_store.SimpleDataStoreCI;
import fr.sorbonne_u.cps.data_store.SimpleDataStoreConnector;
import fr.sorbonne_u.cps.data_store.SimpleDataStoreOutboundPort;
import fr.sorbonne_u.exceptions.PreconditionException;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

// -----------------------------------------------------------------------------
/**
 * The class <code>DataStoreClient</code> implements a simple data store client
 * able to execute a test scenario.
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
@RequiredInterfaces(required = {SimpleDataStoreCI.class})
// -----------------------------------------------------------------------------
public class			DataStoreClient
extends		AbstractComponent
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
	 * @param testScenario	test scenario in which this component participate.
	 */
	protected			DataStoreClient(
		String reflectionInboundPortURI,
		TestScenario testScenario
		)
	{
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);

		// Preconditions checking
		assert	testScenario != null && testScenario.entityAppearsIn(
												getReflectionInboundPortURI()) :
				new PreconditionException(
						"testScenario != null && testScenario.entityAppearsIn("
						+ "getReflectionInboundPortURI())");

		this.testScenario = testScenario;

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
	 * @return	true if the outbound port is currently connected to the simple data store.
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
	 * @return	the outbound port connected to the simple data store component.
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
	 * pre	{@code key != null}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key			key in the key/value pair to be added.
	 * @param value			value in the key/value pair to be added.
	 * @throws Exception	<i>to do</i>.
	 */
	protected Serializable	putTestAction(String key, Serializable value)
	throws Exception
	{
		assert	key != null : new PreconditionException("key != null");

		this.traceMessage(" puts " + key + " with value " + value + "\n");
		return this.outPort.put(key, value);
	}

	/**
	 * execute a gett- action for this component.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code key != null}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key			key which associated value must be retrieved.
	 * @return				the value associated with {@code key} or {@code null if none was.}
	 * @throws Exception	<i>to do</i>.
	 */
	protected Serializable	getTestAction(String key) throws Exception
	{
		assert	key != null : new PreconditionException("key != null");

		Serializable ret = this.outPort.get(key);
		this.traceMessage(" gets value " + ret + " for key " + key + "\n");
		return ret;
	}

	/**
	 * execute a remove action for this component.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code key != null}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param key			key which key/value pair must be removed.
	 * @return				the value previously associated with {@code key} or {@code null if none was.}
	 * @throws Exception	<i>to do</i>.
	 */
	protected Serializable	remove(String key) throws Exception
	{
		assert	key != null : new PreconditionException("key != null");

		Serializable ret = this.outPort.remove(key);
		this.traceMessage(
				" returns value " + ret + " from removing the pair with key "
				+ key + "\n");
		return ret;
	}
}
// -----------------------------------------------------------------------------
