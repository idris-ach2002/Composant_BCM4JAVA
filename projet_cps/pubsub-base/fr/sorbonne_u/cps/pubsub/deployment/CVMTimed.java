package fr.sorbonne_u.cps.pubsub.deployment;

import java.time.Instant;
import java.util.concurrent.TimeUnit;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.cvm.AbstractCVM;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.components.utils.tests.TestStep;
import fr.sorbonne_u.components.utils.tests.TestStepI;
import fr.sorbonne_u.cps.meteo.composants.clients_privileges.Administrator;
import fr.sorbonne_u.cps.meteo.composants.clients_privileges.Manager;
import fr.sorbonne_u.cps.meteo.composants.eolienne.Eolienne;
import fr.sorbonne_u.cps.meteo.composants.meteo_station.MeteoStation;
import fr.sorbonne_u.cps.meteo.composants.office.MeteoOffice;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.system.WindObservationSample;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;
import fr.sorbonne_u.exceptions.VerboseException;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * Realistic timed scenario for the final CPS pub/sub demonstration.
 *
 * The scenario avoids random functional tests. Weather observations and alerts
 * are typed domain objects and are sent on application-specific messages. The
 * only strings left here are channel names and component URIs, because these are
 * part of the pub/sub and BCM4Java APIs.
 */
public class CVMTimed extends AbstractCVM {

	/**
	 * Attribute storing the clock uri associated with this instance.
	 */
	public static final String CLOCK_URI = "meteo-test-clock";
	/**
	 * Attribute storing the start instant associated with this instance.
	 */
	public static final String START_INSTANT = "2026-02-24T09:00:00.00Z";
	/**
	 * Attribute storing the end instant associated with this instance.
	 */
	public static final String END_INSTANT   = "2026-02-24T09:04:20.00Z";

	/**
	 * Attribute storing the delay to start associated with this instance.
	 */
	public static final long DELAY_TO_START = 4000L;
	/**
	 * Attribute storing the end sleep duration associated with this instance.
	 */
	public static final long END_SLEEP_DURATION = 8000L;
	/**
	 * Attribute storing the acceleration factor associated with this instance.
	 */
	public static final double ACCELERATION_FACTOR = 10.0;

	/**
	 * Attribute storing the execution duration associated with this instance.
	 */
	public static final long EXECUTION_DURATION =
			(long) (DELAY_TO_START + 1000L +
			((Instant.parse(END_INSTANT).toEpochMilli() - Instant.parse(START_INSTANT).toEpochMilli())
					/ ACCELERATION_FACTOR));

	/**
	 * Attribute storing the admin uri associated with this instance.
	 */
	public static final String ADMIN_URI = "admin-premium";
	/**
	 * Attribute storing the manager uri associated with this instance.
	 */
	public static final String MANAGER_URI = "manager-standard";

	/**
	 * Attribute storing the ms north uri associated with this instance.
	 */
	public static final String MS_NORTH_URI = "meteo-station-north";
	/**
	 * Attribute storing the ms south uri associated with this instance.
	 */
	public static final String MS_SOUTH_URI = "meteo-station-south";
	/**
	 * Attribute storing the ms coast uri associated with this instance.
	 */
	public static final String MS_COAST_URI = "meteo-station-coast";

	/**
	 * Attribute storing the mo north uri associated with this instance.
	 */
	public static final String MO_NORTH_URI = "meteo-office-north";
	/**
	 * Attribute storing the mo coast uri associated with this instance.
	 */
	public static final String MO_COAST_URI = "meteo-office-coast";

	/**
	 * Attribute storing the eol north uri associated with this instance.
	 */
	public static final String EOL_NORTH_URI = "eolienne-north";
	/**
	 * Attribute storing the eol south uri associated with this instance.
	 */
	public static final String EOL_SOUTH_URI = "eolienne-south";
	/**
	 * Attribute storing the eol coast uri associated with this instance.
	 */
	public static final String EOL_COAST_URI = "eolienne-coast";
	/**
	 * Attribute storing the eol backup uri associated with this instance.
	 */
	public static final String EOL_BACKUP_URI = "eolienne-backup";

	/**
	 * Attribute storing the wind north associated with this instance.
	 */
	public static final String WIND_NORTH = "wind-north";
	/**
	 * Attribute storing the wind south associated with this instance.
	 */
	public static final String WIND_SOUTH = "wind-south";
	/**
	 * Attribute storing the wind coast associated with this instance.
	 */
	public static final String WIND_COAST = "wind-coast";
	/**
	 * Attribute storing the alerts associated with this instance.
	 */
	public static final String ALERTS = "alerts";

	/**
	 * Create an instance of <code>CVMTimed</code>.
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
	public CVMTimed() throws Exception {
		super();
	}

	/**
	 * Implementation of the inherited <code>deploy</code> operation.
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
	public void deploy() throws Exception {
		long current = System.currentTimeMillis();
		long unixEpochStartTimeInNanos = TimeUnit.MILLISECONDS.toNanos(current + DELAY_TO_START);
		Instant startInstant = Instant.parse(START_INSTANT);

		TestScenario scenario = testScenario();

		String uriBroker = AbstractComponent.createComponent(
				Broker.class.getCanonicalName(),
				new Object[] { 5, 10, 3, 5, 6 });
		assert this.isDeployedComponent(uriBroker);
		System.out.println("Broker passed");

		String uri = AbstractComponent.createComponent(
				Administrator.class.getCanonicalName(),
				new Object[] { ADMIN_URI, scenario, 0, 0 });
		assert ADMIN_URI.equals(uri);
		System.out.println("Administrator passed");

		uri = AbstractComponent.createComponent(
				Manager.class.getCanonicalName(),
				new Object[] { MANAGER_URI, scenario, 0, 1 });
		assert MANAGER_URI.equals(uri);
		System.out.println("StandardManager passed");

		AbstractComponent.createComponent(Eolienne.class.getCanonicalName(),
				new Object[] { EOL_NORTH_URI, scenario, "E-NORTH", "NORTH", WIND_NORTH, ALERTS, 0, 160, 780, 3, 0 });
		AbstractComponent.createComponent(Eolienne.class.getCanonicalName(),
				new Object[] { EOL_SOUTH_URI, scenario, "E-SOUTH", "SOUTH", WIND_SOUTH, ALERTS, 1, 740, 160, 3, 1 });
		AbstractComponent.createComponent(Eolienne.class.getCanonicalName(),
				new Object[] { EOL_COAST_URI, scenario, "E-COAST", "COAST", WIND_COAST, ALERTS, 2, 200, 180, 3, 2 });
		AbstractComponent.createComponent(Eolienne.class.getCanonicalName(),
				new Object[] { EOL_BACKUP_URI, scenario, "E-BACKUP", "NORTH", WIND_NORTH, ALERTS, 3, 250, 760, 3, 3 });

		AbstractComponent.createComponent(MeteoStation.class.getCanonicalName(),
				new Object[] { MS_NORTH_URI, scenario, "S-N1", "NORTH", WIND_NORTH, 120, 820, 1, 1 });
		AbstractComponent.createComponent(MeteoStation.class.getCanonicalName(),
				new Object[] { MS_SOUTH_URI, scenario, "S-S1", "SOUTH", WIND_SOUTH, 780, 160, 1, 2 });
		AbstractComponent.createComponent(MeteoStation.class.getCanonicalName(),
				new Object[] { MS_COAST_URI, scenario, "S-C1", "COAST", WIND_COAST, 120, 180, 1, 3 });

		AbstractComponent.createComponent(MeteoOffice.class.getCanonicalName(),
				new Object[] { MO_NORTH_URI, scenario, "O-N", "NORTH", ALERTS, 2, 1 });
		AbstractComponent.createComponent(MeteoOffice.class.getCanonicalName(),
				new Object[] { MO_COAST_URI, scenario, "O-C", "COAST", ALERTS, 2, 2 });

		AbstractComponent.createComponent(
				ClocksServer.class.getCanonicalName(),
				new Object[] { CLOCK_URI, unixEpochStartTimeInNanos, startInstant, ACCELERATION_FACTOR });

		super.deploy();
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

			CVMTimed cvm = new CVMTimed();
			cvm.startStandardLifeCycle(EXECUTION_DURATION + 30000L);
			Thread.sleep(END_SLEEP_DURATION);
			System.exit(0);
		} catch (Throwable e) {
			e.printStackTrace();
		}
	}

	/**
	 * Return the test scenario value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 * @throws VerboseException	if the operation cannot be completed.
	 */
	public static TestScenario testScenario() throws VerboseException {
		Instant start = Instant.parse(START_INSTANT);
		Instant end = Instant.parse(END_INSTANT);

		Instant tAdminReg = start.plusSeconds(5);
		Instant tAdminPlug = start.plusSeconds(7);
		Instant tAdminCreate = start.plusSeconds(10);

		Instant tManagerReg = start.plusSeconds(12);
		Instant tManagerPlug = start.plusSeconds(14);
		Instant tManagerQuota = start.plusSeconds(16);
		Instant tManagerDestroy = start.plusSeconds(18);

		Instant tEolReg = start.plusSeconds(20);
		Instant tEolSub = start.plusSeconds(24);
		Instant tBackupArmFuture1 = start.plusSeconds(26);
		Instant tBackupArmFuture2 = start.plusSeconds(27);
		Instant tCoastTimedWait = start.plusSeconds(28);

		Instant tStationsReg = start.plusSeconds(30);
		Instant tStationsPlug = start.plusSeconds(32);
		Instant tOfficesReg = start.plusSeconds(34);
		Instant tOfficesPlug = start.plusSeconds(36);

		Instant tWave1 = start.plusSeconds(45);
		Instant tCheckFuture = start.plusSeconds(50);
		Instant tSwitchFilter = start.plusSeconds(52);
		Instant tWave2 = start.plusSeconds(55);
		Instant tSouthUnsub = start.plusSeconds(58);
		Instant tWave3 = start.plusSeconds(60);
		Instant tSouthResub = start.plusSeconds(63);
		Instant tWave4 = start.plusSeconds(65);
		Instant tOrangeAlerts = start.plusSeconds(68);
		Instant tRedAlert = start.plusSeconds(75);
		Instant tAfterRedWave = start.plusSeconds(80);
		Instant tGreenNorth = start.plusSeconds(84);
		Instant tAfterGreenWave = start.plusSeconds(86);
		Instant tDestroyCoast = start.plusSeconds(92);
		Instant tAsyncNotifyAfterDestroy = start.plusSeconds(94);

		return new TestScenario(
				CLOCK_URI,
				start,
				end,
				new TestStepI[] {

					new TestStep(CLOCK_URI, ADMIN_URI, tAdminReg,
							owner -> ((Administrator) owner).doRegisterPremium()),
					new TestStep(CLOCK_URI, ADMIN_URI, tAdminPlug,
							owner -> ((Administrator) owner).doInstallPrivilegedPlugin()),
					new TestStep(CLOCK_URI, ADMIN_URI, tAdminCreate,
							owner -> {
								Administrator a = (Administrator) owner;
								a.doCreateChannel(WIND_NORTH);
								a.doCreateChannel(WIND_SOUTH);
								a.doCreateChannel(WIND_COAST);
								a.doCreateChannel(ALERTS);
							}),

					new TestStep(CLOCK_URI, MANAGER_URI, tManagerReg,
							owner -> ((Manager) owner).doRegisterStandard()),
					new TestStep(CLOCK_URI, MANAGER_URI, tManagerPlug,
							owner -> ((Manager) owner).doInstallPrivilegedPlugin()),
					new TestStep(CLOCK_URI, MANAGER_URI, tManagerQuota,
							owner -> ((Manager) owner).doCreateUntilQuota("std-extra-", 7)),
					new TestStep(CLOCK_URI, MANAGER_URI, tManagerDestroy,
							owner -> ((Manager) owner).doDestroyChannel("std-extra-1")),

					new TestStep(CLOCK_URI, EOL_NORTH_URI, tEolReg,
							owner -> ((Eolienne) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, EOL_SOUTH_URI, tEolReg,
							owner -> ((Eolienne) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, EOL_COAST_URI, tEolReg,
							owner -> ((Eolienne) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, EOL_BACKUP_URI, tEolReg,
							owner -> ((Eolienne) owner).doRegisterFree()),

					new TestStep(CLOCK_URI, EOL_NORTH_URI, tEolSub,
							owner -> ((Eolienne) owner).doSubscribe()),
					new TestStep(CLOCK_URI, EOL_SOUTH_URI, tEolSub,
							owner -> ((Eolienne) owner).doSubscribe()),
					new TestStep(CLOCK_URI, EOL_COAST_URI, tEolSub,
							owner -> ((Eolienne) owner).doSubscribe()),
					new TestStep(CLOCK_URI, EOL_BACKUP_URI, tEolSub,
							owner -> ((Eolienne) owner).doSubscribe()),

					new TestStep(CLOCK_URI, EOL_BACKUP_URI, tBackupArmFuture1,
							owner -> ((Eolienne) owner).doArmWindFuture()),
					new TestStep(CLOCK_URI, EOL_BACKUP_URI, tBackupArmFuture2,
							owner -> ((Eolienne) owner).doArmWindFuture()),
					new TestStep(CLOCK_URI, EOL_COAST_URI, tCoastTimedWait,
							owner -> ((Eolienne) owner).doWaitForAlertTimeout(3000)),

					new TestStep(CLOCK_URI, MS_NORTH_URI, tStationsReg,
							owner -> ((MeteoStation) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, MS_SOUTH_URI, tStationsReg,
							owner -> ((MeteoStation) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, MS_COAST_URI, tStationsReg,
							owner -> ((MeteoStation) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, MS_NORTH_URI, tStationsPlug,
							owner -> ((MeteoStation) owner).doInstallPublishingPlugin()),
					new TestStep(CLOCK_URI, MS_SOUTH_URI, tStationsPlug,
							owner -> ((MeteoStation) owner).doInstallPublishingPlugin()),
					new TestStep(CLOCK_URI, MS_COAST_URI, tStationsPlug,
							owner -> ((MeteoStation) owner).doInstallPublishingPlugin()),

					new TestStep(CLOCK_URI, MO_NORTH_URI, tOfficesReg,
							owner -> ((MeteoOffice) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, MO_COAST_URI, tOfficesReg,
							owner -> ((MeteoOffice) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, MO_NORTH_URI, tOfficesPlug,
							owner -> ((MeteoOffice) owner).doInstallPublishingPlugin()),
					new TestStep(CLOCK_URI, MO_COAST_URI, tOfficesPlug,
							owner -> ((MeteoOffice) owner).doInstallPublishingPlugin()),

					// Wave 1: deterministic observations across three distinct regions.
					new TestStep(CLOCK_URI, MS_NORTH_URI, tWave1,
							owner -> ((MeteoStation) owner).doPublishBurst(
									WindObservationSample.of(10.0, 20.0, 14.0),
									WindObservationSample.of(18.0, 15.0, 22.0),
									WindObservationSample.of(24.0, 5.0, 38.0))),
					new TestStep(CLOCK_URI, MS_SOUTH_URI, tWave1,
							owner -> ((MeteoStation) owner).doPublishBurst(
									WindObservationSample.of(9.0, 120.0, 11.0),
									WindObservationSample.of(7.0, 250.0, 9.0),
									WindObservationSample.of(10.0, 150.0, 13.0))),
					new TestStep(CLOCK_URI, MS_COAST_URI, tWave1,
							owner -> ((MeteoStation) owner).doPublishBurst(
									WindObservationSample.of(22.0, 260.0, 40.0),
									WindObservationSample.of(12.0, 280.0, 18.0),
									WindObservationSample.of(25.0, 270.0, 45.0))),

					new TestStep(CLOCK_URI, EOL_BACKUP_URI, tCheckFuture,
							owner -> ((Eolienne) owner).doCheckWindFuture()),
					new TestStep(CLOCK_URI, EOL_NORTH_URI, tSwitchFilter,
							owner -> ((Eolienne) owner).doSwitchToExtremeWindFilter()),

					// Wave 2: only the last NORTH sample satisfies the new multi-property extreme filter.
					new TestStep(CLOCK_URI, MS_NORTH_URI, tWave2,
							owner -> ((MeteoStation) owner).doPublishBurst(
									WindObservationSample.of(16.0, 40.0, 19.0),
									WindObservationSample.of(20.0, 10.0, 28.0),
									WindObservationSample.of(23.0, 2.0, 37.0))),

					new TestStep(CLOCK_URI, EOL_SOUTH_URI, tSouthUnsub,
							owner -> ((Eolienne) owner).doUnsubscribeWind()),
					new TestStep(CLOCK_URI, MS_SOUTH_URI, tWave3,
							owner -> ((MeteoStation) owner).doPublishBurst(
									WindObservationSample.of(12.0, 140.0, 16.0),
									WindObservationSample.of(15.0, 170.0, 20.0))),
					new TestStep(CLOCK_URI, EOL_SOUTH_URI, tSouthResub,
							owner -> ((Eolienne) owner).doResubscribeWind()),
					new TestStep(CLOCK_URI, MS_SOUTH_URI, tWave4,
							owner -> ((MeteoStation) owner).doPublishBurst(
									WindObservationSample.of(13.0, 150.0, 18.0),
									WindObservationSample.of(11.0, 100.0, 14.0))),

					new TestStep(CLOCK_URI, MO_COAST_URI, tOrangeAlerts,
							owner -> ((MeteoOffice) owner).doPublishAlert(MeteoAlertI.AlertType.FLOODING,
									MeteoAlertI.Level.ORANGE, 45)),
					new TestStep(CLOCK_URI, MO_NORTH_URI, tOrangeAlerts,
							owner -> ((MeteoOffice) owner).doPublishAlert(MeteoAlertI.AlertType.STORM,
									MeteoAlertI.Level.ORANGE, 30)),
					new TestStep(CLOCK_URI, MO_NORTH_URI, tRedAlert,
							owner -> ((MeteoOffice) owner).doPublishAlert(MeteoAlertI.AlertType.STORM,
									MeteoAlertI.Level.RED, 60)),
					new TestStep(CLOCK_URI, MS_NORTH_URI, tAfterRedWave,
							owner -> ((MeteoStation) owner).doPublishBurst(
									WindObservationSample.of(22.0, 10.0, 32.0),
									WindObservationSample.of(26.0, 8.0, 40.0))),
					new TestStep(CLOCK_URI, MO_NORTH_URI, tGreenNorth,
							owner -> ((MeteoOffice) owner).doPublishAlert(MeteoAlertI.AlertType.STORM,
									MeteoAlertI.Level.GREEN, 15)),
					new TestStep(CLOCK_URI, MS_NORTH_URI, tAfterGreenWave,
							owner -> ((MeteoStation) owner).doPublishBurst(
									WindObservationSample.of(18.0, 25.0, 24.0))),

					new TestStep(CLOCK_URI, ADMIN_URI, tDestroyCoast,
							owner -> ((Administrator) owner).doDestroyChannelNow(WIND_COAST)),
					new TestStep(CLOCK_URI, MS_COAST_URI, tAsyncNotifyAfterDestroy,
							owner -> ((MeteoStation) owner).doAsyncPublishBurstAndNotify(
									WindObservationSample.of(29.0, 255.0, 52.0)))
				});
	}
}
