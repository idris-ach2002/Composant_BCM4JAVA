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

import fr.sorbonne_u.components.cvm.AbstractCVM;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.components.utils.tests.TestStep;
import fr.sorbonne_u.components.utils.tests.TestStepI;
import fr.sorbonne_u.cps.data_store.SimpleDataStore;
import fr.sorbonne_u.cps.data_store.exceptions.NullKeyException;
import fr.sorbonne_u.exceptions.VerboseException;
import fr.sorbonne_u.utils.aclocks.ClocksServer;
import java.io.Serializable;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import fr.sorbonne_u.components.AbstractComponent;

// -----------------------------------------------------------------------------
/**
 * The class <code>CVM</code> scripts the deployment and the execution of a
 * minimal test scenario for the simple data store example.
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
public class			CVM
extends		AbstractCVM
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	/** for test scenarios a {@code Clock} is used to get a time-triggered
	 *  synchronisation among the actions of components.					*/
	public static String			CLOCK_URI = "test-clock";
	/** start virtual instant in the test scenario, as a string to be
	 *  parsed.																*/
	public static String			START_INSTANT = "2026-01-30T09:00:00.00Z";
	/** end virtual instant in the test scenario, as a string to be parsed.	*/
	public static String			END_INSTANT = "2026-01-30T09:02:00.00Z";

	/** delay before starting the test scenario, leaving time to build and
	 *  initialise and start the components; this delay is estimated given the
	 *  complexity of the initialisation. It could need to be revised if the
	 *  computer on which the application is run is less powerful, hence
	 *  takes more time.													*/
	public static long				DELAY_TO_START = 1000L;
	/** duration of the sleep at the end of the execution before exiting
	 *  the JVM (leaves some time to scrutinise the traces in component
	 *  trace windows if they are used.										*/
	public static long				END_SLEEP_DURATION = 1000000L;
	/** the acceleration factor applied to the {@code Instant} time
	 *  reference to run the test faster or slower than real time.		 	*/
	public static double			ACCELERATION_FACTOR = 60.0;
	/** duration of the execution; used to start the life-cycle for enough
	 *  time to completely execute the test scenario plus a margin.			*/
	public static long				EXECUTION_DURATION =
		(long) (DELAY_TO_START + 1000L + 			// start and end margins
					((Instant.parse(END_INSTANT).toEpochMilli() -
							Instant.parse(START_INSTANT).toEpochMilli())
														/ACCELERATION_FACTOR));

	/** component URI for the first simple data store client.				*/
	public static final String		CLIENT1_URI = "simple-data-store-client-1";
	/** component URI for the second simple data store client.				*/
	public static final String		CLIENT2_URI = "simple-data-store-client-2";

	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	/**
	 * create a new component virtual machine instance.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @throws Exception	<i>to do</i>.
	 */
	public				CVM() throws Exception
	{

	}

	// -------------------------------------------------------------------------
	// Methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.components.cvm.AbstractCVM#deploy()
	 */
	@Override
	public void			deploy() throws Exception
	{
		long current = System.currentTimeMillis();
		// start time of the components in Unix epoch time in nanoseconds
		long unixEpochStartTimeInNanos =
				TimeUnit.MILLISECONDS.toNanos(current + DELAY_TO_START);
		// start instant used for time-triggered synchronisation in the test
		// scenario
		Instant	startInstant = Instant.parse(START_INSTANT);
		// test scenario to be executed, defined below
		TestScenario testScenario = testScenario();

		// create the first simple data store client component
		String client1 =
				AbstractComponent.createComponent(
						DataStoreClient.class.getCanonicalName(),
						new Object[] {CLIENT1_URI, testScenario});
		// check that the first client component has the right URI
		assert	CLIENT1_URI.equals(client1);

		// create the second simple data store client component
		String client2 =
				AbstractComponent.createComponent(
						DataStoreClient.class.getCanonicalName(),
						new Object[] {CLIENT2_URI, testScenario});
		// check that the second client component has the right URI
		assert	CLIENT2_URI.equals(client2);

		// create the simple data store component
		AbstractComponent.createComponent(
				SimpleDataStore.class.getCanonicalName(),
				new Object[]{});

		// create the clock server and the clock used tp synchronise the
		// components actions in the test scenario
		AbstractComponent.createComponent(
				ClocksServer.class.getCanonicalName(),
				new Object[] {
					CLOCK_URI,		// must use the same in the test scenario
					unixEpochStartTimeInNanos,
					startInstant,	// idem
					ACCELERATION_FACTOR
				});

		super.deploy();
	}

	public static void	main(String[] args)
	{
		try {
			VerboseException.VERBOSE = false;
			VerboseException.PRINT_STACK_TRACE = false;

			CVM cvm = new CVM();
			cvm.startStandardLifeCycle(EXECUTION_DURATION);
			Thread.sleep(END_SLEEP_DURATION);
			System.exit(0);
		} catch (Throwable e) {
			e.printStackTrace();
		}
	}

	// -------------------------------------------------------------------------
	// Test scenarios
	// -------------------------------------------------------------------------

	/**
	 * return a test scenario without simulation for testing the simple data
	 * store component.
	 * 
	 * <p><strong>Description</strong></p>
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @return					a test scenario for the testing of the simple data store.
	 * @throws VerboseException	<i>to do</i>.
	 */
	public static TestScenario	testScenario() throws VerboseException
	{
		Instant startInstant = Instant.parse(START_INSTANT);
		Instant endInstant = Instant.parse(END_INSTANT);

		// test values
		String key1 = "x";
		Double value1 = 1000.0;

		// instant at which the first client component will make its put
		Instant putInstant = startInstant.plusSeconds(10);
		// instant at which the first client component will make its put
		Instant putInstant1 = startInstant.plusSeconds(13);
		// instant at which the first client component will make its put
		Instant asyncPutInstant = startInstant.plusSeconds(16);
		// instant at which the second client component will make its get
		Instant getInstant = startInstant.plusSeconds(20);
		// instant at which the second client component will make its get
		Instant getInstant1 = startInstant.plusSeconds(25);
		// instant at which the first client component will make its remove
		Instant removeInstant = startInstant.plusSeconds(30);
		// instant at which the first client component will make remove(null)
		Instant removeInstant1 = startInstant.plusSeconds(35);
		// instant at which the first client component will make
		// asyncRemove(null)
		Instant asyncRemoveInstant = startInstant.plusSeconds(40);
		
		return new TestScenario(
			CLOCK_URI,		// URI of the clock used to synchronise
			startInstant,	// start instant on which actions times are based
			endInstant,		// end instant, the upper bound for actions times
			new TestStepI[] {
				new TestStep(
					CLOCK_URI,		// FIXME: should not have to be repeated
					CLIENT1_URI,	// URI of the component performing the action
					putInstant,		// instant at which the action will be executed
					owner -> {		// action, as a lambda expression
						// a normal put that succeeds
						try {
							((DataStoreClient)owner).putTestAction(key1, value1);
						} catch (Exception e) {
							System.err.println(
									"put(\"" + key1 + "\", " + value1 +
									") test failed with exception " + e);
						}
					}),
				new TestStep(
					CLOCK_URI,		// FIXME: should not have to be repeated
					CLIENT1_URI,	// URI of the component performing the action
					putInstant1,	// instant at which the action will be executed
					owner -> {		// action, as a lambda expression
						// a put with null key that must throw NullKeyException
						try {
							((DataStoreClient)owner).
													putTestAction(null, value1);
						} catch (NullKeyException e) {
							System.err.println(
									"put(null, " + value1 +
									") test correctly raises exception " + e);
						} catch (Throwable e) {
							System.err.println("oups: " + e);
						}
					}),
				new TestStep(
					CLOCK_URI,		// FIXME: should not have to be repeated
					CLIENT1_URI,	// URI of the component performing the action
					asyncPutInstant,// instant at which the action will be executed
					owner -> {		// action, as a lambda expression
						// an asynchronous put with a null key; the
						// NullKeyException is notified through the method
						// notifyAbnormalTermination in the data store client
						try {
							((DataStoreClient)owner).
											asyncPutTestAction(null, value1);
						} catch (Exception e) {
							System.err.println(
									"asyncPut(null, " + value1 +
									") test failed with exception " + e);
						}
					}),
				new TestStep(
					CLOCK_URI,		// FIXME: should not have to be repeated
					CLIENT2_URI,	// URI of the component performing the action
					getInstant,		// instant at which the action will be executed
					owner -> {		// action, as a lambda expression
						// a normal get that succeeds
						try {
							Serializable v =
								((DataStoreClient)owner).getTestAction(key1);
							assert	value1.equals(v) : "get test failed!";
						} catch (Exception e) {
							System.err.println(
									"get(\"" + key1 +
									"\") test failed with exception " + e);
						}
					}),
				new TestStep(
					CLOCK_URI,		// FIXME: should not have to be repeated
					CLIENT2_URI,	// URI of the component performing the action
					getInstant1,	// instant at which the action will be executed
					owner -> {		// action, as a lambda expression
						// a get with key null that throws an AssertionError
						// with cause PreconditionException
						try {
							Serializable v =
								((DataStoreClient)owner).getTestAction(null);
							assert	value1.equals(v) : "get(null) test failed!";
						} catch (Throwable e) {
							System.err.println(
									"get(null) test correctly raises exception "
									+ e);
						}
					}),
				new TestStep(
					CLOCK_URI,		// FIXME: should not have to be repeated
					CLIENT1_URI,	// URI of the component performing the action
					removeInstant,	// instant at which the action will be executed
					owner -> {		// action, as a lambda expression
						// a normal remove that succeeds
						try {
							Serializable v =
								((DataStoreClient)owner).removeTestAction(key1);
							assert	value1.equals(v) :
									"remove(\"" + key1 + ") test failed!";
							} catch (Exception e) {
								System.err.println(
										"remove(\"" + key1 +
										"\") test failed with exception " + e);
							}
						}),
				new TestStep(
					CLOCK_URI,		// FIXME: should not have to be repeated
					CLIENT1_URI,	// URI of the component performing the action
					removeInstant1,	// instant at which the action will be executed
					owner -> {		// action, as a lambda expression
						// a remove with key null that throws an AssertionError
						// with cause PreconditionException
						try {
							((DataStoreClient)owner).removeTestAction(null);
						} catch (Throwable e) {
							System.err.println(
									"remove(null) test correctly raises "
									+ "exception " + e);
						}
					}),
				new TestStep(
					CLOCK_URI,			// FIXME: should not have to be repeated
					CLIENT1_URI,		// URI of the component performing the action
					asyncRemoveInstant,	// instant at which the action will be executed
					owner -> {			// action, as a lambda expression
						// an asynchronous remove with a null key; the
						// AssertionError with cause PreconditionException is
						// notified through the method notifyAbnormalTermination
						// in the data store client
						try {
							((DataStoreClient)owner).
												asyncRemoveTestAction(null);
						} catch (Exception e) {
							System.err.println(
									"asyncRemove(null) test failed with "
									+ "exception " + e);
						}
					})
				});
	}
}
// -----------------------------------------------------------------------------
