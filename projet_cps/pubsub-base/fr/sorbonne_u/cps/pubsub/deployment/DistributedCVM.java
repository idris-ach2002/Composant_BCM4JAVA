package fr.sorbonne_u.cps.pubsub.deployment;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.cvm.AbstractCVM;
import fr.sorbonne_u.components.cvm.AbstractDistributedCVM;
import fr.sorbonne_u.components.helpers.CVMDebugModes;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.meteo.composants.clients_privileges.Administrator;
import fr.sorbonne_u.cps.meteo.composants.clients_privileges.Manager;
import fr.sorbonne_u.cps.meteo.composants.eolienne.Eolienne;
import fr.sorbonne_u.cps.meteo.composants.meteo_station.MeteoStation;
import fr.sorbonne_u.cps.meteo.composants.office.MeteoOffice;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBroker;
import fr.sorbonne_u.exceptions.VerboseException;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * Distributed deployment of the pub/sub broker over three JVMs.
 * Each JVM hosts one broker and a subset of the weather/windmill clients.
 */
public class DistributedCVM extends AbstractDistributedCVM {
	/**
	 * Attribute storing the north jvm uri associated with this instance.
	 */
	public static final String NORTH_JVM_URI = "northjvm";
	/**
	 * Attribute storing the south jvm uri associated with this instance.
	 */
	public static final String SOUTH_JVM_URI = "southjvm";
	/**
	 * Attribute storing the coast jvm uri associated with this instance.
	 */
	public static final String COAST_JVM_URI = "coastjvm";

	/**
	 * Attribute storing the clock uri associated with this instance.
	 */
	public static final String CLOCK_URI = CVMTimed.CLOCK_URI;
	/**
	 * Attribute storing the start instant associated with this instance.
	 */
	public static final String START_INSTANT = CVMTimed.START_INSTANT;
	/**
	 * Attribute storing the end instant associated with this instance.
	 */
	public static final String END_INSTANT = CVMTimed.END_INSTANT;
	/**
	 * Attribute storing the delay to start associated with this instance.
	 */
	public static final long DELAY_TO_START = CVMTimed.DELAY_TO_START;
	/**
	 * Attribute storing the end sleep duration associated with this instance.
	 */
	public static final long END_SLEEP_DURATION = CVMTimed.END_SLEEP_DURATION;
	/**
	 * Attribute storing the acceleration factor associated with this instance.
	 */
	public static final double ACCELERATION_FACTOR = CVMTimed.ACCELERATION_FACTOR;

	/**
	 * Attribute storing the execution duration associated with this instance.
	 */
	public static final long EXECUTION_DURATION =
			(long) (DELAY_TO_START + 1000L +
			((Instant.parse(END_INSTANT).toEpochMilli() - Instant.parse(START_INSTANT).toEpochMilli())
					/ ACCELERATION_FACTOR));

	/**
	 * Create an instance of <code>DistributedCVM</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param args	the args used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	public DistributedCVM(String[] args) throws Exception {
		super(args);
	}

	/**
	 * Implementation of the inherited <code>instantiateAndPublish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void instantiateAndPublish() throws Exception {
		AbstractCVM.DEBUG_MODE.add(CVMDebugModes.LIFE_CYCLE);
		//AbstractCVM.DEBUG_MODE.add(CVMDebugModes.INTERFACES);
		//AbstractCVM.DEBUG_MODE.add(CVMDebugModes.PORTS);
		//AbstractCVM.DEBUG_MODE.add(CVMDebugModes.CONNECTING);
		//AbstractCVM.DEBUG_MODE.add(CVMDebugModes.CALLING);
		//AbstractCVM.DEBUG_MODE.add(CVMDebugModes.EXECUTOR_SERVICES);

		long current = System.currentTimeMillis();
		long unixEpochStartTimeInNanos = TimeUnit.MILLISECONDS.toNanos(current + DELAY_TO_START);
		Instant startInstant = Instant.parse(START_INSTANT);
		TestScenario scenario = CVMTimed.testScenario();

		if (thisJVMURI.equals(NORTH_JVM_URI)) {
			AbstractComponent.createComponent(
					DistributedBroker.class.getCanonicalName(),
					new Object[] { NORTH_JVM_URI, new String[] { SOUTH_JVM_URI, COAST_JVM_URI }, 5, 10, 3, 5, 6, 1, 0 });

			AbstractComponent.createComponent(
					Administrator.class.getCanonicalName(),
					new Object[] { CVMTimed.ADMIN_URI, scenario, 0, 0 });
			AbstractComponent.createComponent(
					Eolienne.class.getCanonicalName(),
					new Object[] { CVMTimed.EOL_NORTH_URI, scenario, "E-NORTH", "NORTH", CVMTimed.WIND_NORTH, CVMTimed.ALERTS, 0, 160, 780, 3, 0 });
			AbstractComponent.createComponent(
					MeteoStation.class.getCanonicalName(),
					new Object[] { CVMTimed.MS_NORTH_URI, scenario, "S-N1", "NORTH", CVMTimed.WIND_NORTH, 120, 820, 1, 1 });
			AbstractComponent.createComponent(
					MeteoOffice.class.getCanonicalName(),
					new Object[] { CVMTimed.MO_NORTH_URI, scenario, "O-N", "NORTH", CVMTimed.ALERTS, 2, 1 });
			AbstractComponent.createComponent(
					ClocksServer.class.getCanonicalName(),
					new Object[] { CLOCK_URI, unixEpochStartTimeInNanos, startInstant, ACCELERATION_FACTOR });
		} else if (thisJVMURI.equals(SOUTH_JVM_URI)) {
			AbstractComponent.createComponent(
					DistributedBroker.class.getCanonicalName(),
					new Object[] { SOUTH_JVM_URI, new String[] { NORTH_JVM_URI, COAST_JVM_URI }, 5, 10, 3, 5, 6, 1, 1 });

			AbstractComponent.createComponent(
					Manager.class.getCanonicalName(),
					new Object[] { CVMTimed.MANAGER_URI, scenario, 0, 1 });
			AbstractComponent.createComponent(
					Eolienne.class.getCanonicalName(),
					new Object[] { CVMTimed.EOL_SOUTH_URI, scenario, "E-SOUTH", "SOUTH", CVMTimed.WIND_SOUTH, CVMTimed.ALERTS, 1, 740, 160, 3, 1 });
			AbstractComponent.createComponent(
					MeteoStation.class.getCanonicalName(),
					new Object[] { CVMTimed.MS_SOUTH_URI, scenario, "S-S1", "SOUTH", CVMTimed.WIND_SOUTH, 780, 160, 1, 2 });
		} else if (thisJVMURI.equals(COAST_JVM_URI)) {
			AbstractComponent.createComponent(
					DistributedBroker.class.getCanonicalName(),
					new Object[] { COAST_JVM_URI, new String[] { NORTH_JVM_URI, SOUTH_JVM_URI }, 5, 10, 3, 5, 6, 1, 2 });

			AbstractComponent.createComponent(
					Eolienne.class.getCanonicalName(),
					new Object[] { CVMTimed.EOL_COAST_URI, scenario, "E-COAST", "COAST", CVMTimed.WIND_COAST, CVMTimed.ALERTS, 2, 200, 180, 3, 2 });
			AbstractComponent.createComponent(
					Eolienne.class.getCanonicalName(),
					new Object[] { CVMTimed.EOL_BACKUP_URI, scenario, "E-BACKUP", "NORTH", CVMTimed.WIND_NORTH, CVMTimed.ALERTS, 3, 250, 760, 3, 3 });
			AbstractComponent.createComponent(
					MeteoStation.class.getCanonicalName(),
					new Object[] { CVMTimed.MS_COAST_URI, scenario, "S-C1", "COAST", CVMTimed.WIND_COAST, 120, 180, 1, 3 });
			AbstractComponent.createComponent(
					MeteoOffice.class.getCanonicalName(),
					new Object[] { CVMTimed.MO_COAST_URI, scenario, "O-C", "COAST", CVMTimed.ALERTS, 2, 2 });
		} else {
			throw new Exception("Unknown JVM URI: " + thisJVMURI);
		}

		super.instantiateAndPublish();
	}

	/**
	 * Execute the <code>main</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param args	the args used by this operation.
	 */
	public static void main(String[] args) {
		try {
			VerboseException.VERBOSE = true;
			VerboseException.PRINT_STACK_TRACE = false;

			DistributedCVM cvm = new DistributedCVM(args);
			cvm.startStandardLifeCycle(EXECUTION_DURATION + 30000L);
			Thread.sleep(END_SLEEP_DURATION);
			System.exit(0);
		} catch (Throwable e) {
			e.printStackTrace();
		}
	}
}
