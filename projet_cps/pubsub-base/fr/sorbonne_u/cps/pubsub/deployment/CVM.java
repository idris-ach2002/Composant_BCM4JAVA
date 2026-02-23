package fr.sorbonne_u.cps.pubsub.deployment;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.components.utils.tests.TestStepI;
import fr.sorbonne_u.cps.meteo.composants.clients_privileges.Administrator;
import fr.sorbonne_u.cps.meteo.composants.clients_privileges.Manager;
import fr.sorbonne_u.cps.meteo.composants.eolienne.Eolienne;
import fr.sorbonne_u.cps.meteo.composants.meteo_station.MeteoStation;
import fr.sorbonne_u.cps.meteo.composants.office.MeteoOffice;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;
import fr.sorbonne_u.exceptions.VerboseException;

/**
 * Deployment scenario (CVM).
 *
 * Extended scenario:
 * - 1 STANDARD privileged client (channel creation/destruction + quota demo)
 * - 1 PREMIUM privileged client (unauthorised destruction + downgrade demo)
 * - 1 FREE observer (subscriptions + filters demo)
 *
 * Plus the existing meteo components (Eolienne, MeteoStations, MeteoOffice).
 */
public class CVM extends fr.sorbonne_u.components.cvm.AbstractCVM {

	private static final int NB_METEO_STATION = 2;
	
	/** for test scenarios a {@code Clock} is used to get a time-triggered
	 *  synchronisation among the actions of components.					*/
	public static String CLOCK_URI = "test-clock";
	/** start virtual instant in the test scenario, as a string to be
	 *  parsed.																*/
	public static String START_INSTANT = "2026-01-30T09:00:00.00Z";
	/** end virtual instant in the test scenario, as a string to be parsed.	*/
	public static String END_INSTANT = "2026-01-30T09:02:00.00Z";

	/** delay before starting the test scenario, leaving time to build and
	 *  initialise and start the components; this delay is estimated given the
	 *  complexity of the initialisation. It could need to be revised if the
	 *  computer on which the application is run is less powerful, hence
	 *  takes more time.													*/
	public static long DELAY_TO_START = 1000L;
	/** duration of the sleep at the end of the execution before exiting
	 *  the JVM (leaves some time to scrutinise the traces in component
	 *  trace windows if they are used.										*/
	public static long END_SLEEP_DURATION = 10000L;
	/** the acceleration factor applied to the {@code Instant} time
	 *  reference to run the test faster or slower than real time.		 	*/
	public static double ACCELERATION_FACTOR = 60.0;
	/** duration of the execution; used to start the life-cycle for enough
	 *  time to completely execute the test scenario plus a margin.			*/
	public static long EXECUTION_DURATION =
		(long) (DELAY_TO_START + 1000L + 			// start and end margins
					((Instant.parse(END_INSTANT).toEpochMilli() -
							Instant.parse(START_INSTANT).toEpochMilli())
														/ACCELERATION_FACTOR));

	public CVM() throws Exception {
		super();
	}
	
	@Override
	public void	deploy() throws Exception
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
	}
	
	public static TestScenario testScenario() throws VerboseException {
		Instant startInstant = Instant.parse(START_INSTANT);
		Instant endInstant = Instant.parse(END_INSTANT);
		
		return new TestScenario(CLOCK_URI,		// URI of the clock used to synchronise
				startInstant,	// start instant on which actions times are based
				endInstant,		// end instant, the upper bound for actions times
				new TestStepI[] {}); // TODO Faire les étapes
	}

	public static void	main(String[] args)
	{
		try {
			VerboseException.VERBOSE = true;
			VerboseException.PRINT_STACK_TRACE = true;

			CVM cvm = new CVM();
			cvm.startStandardLifeCycle(EXECUTION_DURATION);
			Thread.sleep(END_SLEEP_DURATION);
			System.exit(0);
		} catch (Throwable e) {
			e.printStackTrace();
		}
	}

	/*
	@Override
	public void deploy() throws Exception {
		String uriBroker = AbstractComponent.createComponent(
				Broker.class.getCanonicalName(),
				new Object[] {});
		assert this.isDeployedComponent(uriBroker);
		System.out.println("Broker passed");

		// -----------------------------------------------------------------
		// Scenario: privileged clients + observer
		// -----------------------------------------------------------------
		String uri = AbstractComponent.createComponent(
				Administrator.class.getCanonicalName(),
				new Object[] {1, 1});
		assert this.isDeployedComponent(uri);
		System.out.println("PrivilegedChannelManager passed");

		uri = AbstractComponent.createComponent(
				Manager.class.getCanonicalName(),
				new Object[] {2, 1});
		assert this.isDeployedComponent(uri);
		System.out.println("PremiumSupervisor passed");

		/*uri = AbstractComponent.createComponent(
				FreeObserver.class.getCanonicalName(),
				new Object[] {3, 1});
		assert this.isDeployedComponent(uri);
		System.out.println("FreeObserver passed");

		// -----------------------------------------------------------------
		// Existing meteo scenario
		// -----------------------------------------------------------------

		// NOTE: nos composants Meteo* et Eolienne ont des constructeurs sans
		// paramètres. Les anciens paramètres (x,y,...) faisaient planter le
		// déploiement par reflection (fenêtre qui s'ouvre puis fermeture immédiate).
		uri = AbstractComponent.createComponent(
				Eolienne.class.getCanonicalName(),
				new Object[] {});
		assert this.isDeployedComponent(uri);
		System.out.println("Eolienne passed");

		for (int i = 0; i < NB_METEO_STATION; i++) {
			uri = AbstractComponent.createComponent(
					MeteoStation.class.getCanonicalName(),
					new Object[] {0, i});
			assert this.isDeployedComponent(uri);
			System.out.println("MeteoStation" + (i+1) +" passed");
		}

		uri = AbstractComponent.createComponent(
				MeteoOffice.class.getCanonicalName(),
				new Object[] {});
		assert this.isDeployedComponent(uri);
		System.out.println("MeteoOffice passed");

		super.deploy();
	}*/
}
