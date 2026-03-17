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
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;
import fr.sorbonne_u.exceptions.VerboseException;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

public class CVMTimed extends AbstractCVM {

	public static final String CLOCK_URI = "meteo-test-clock";
	public static final String START_INSTANT = "2026-02-24T09:00:00.00Z";
	public static final String END_INSTANT = "2026-02-24T11:00:00.00Z";

	public static final long DELAY_TO_START = 5000L;  // attente pour donner au composant le temps nécessaires pour créer les ports
	public static final long END_SLEEP_DURATION = 10000L; // avant de terminer on attend 10S
	
	public static final double ACCELERATION_FACTOR = 300.0;

	public static final long EXECUTION_DURATION = (long) (DELAY_TO_START + 1000L
			+ ((Instant.parse(END_INSTANT).toEpochMilli() - Instant.parse(START_INSTANT).toEpochMilli())
					/ ACCELERATION_FACTOR));

	// URIs
	public static final String ADMIN_URI = "admin-premium";
	public static final String MANAGER_URI = "manager-standard";

	public static final String MS_NORTH_URI = "meteo-station-north";
	public static final String MS_SOUTH_URI = "meteo-station-south";
	public static final String MS_COAST_URI = "meteo-station-coast";

	public static final String MO_NORTH_URI = "meteo-office-north";
	public static final String MO_COAST_URI = "meteo-office-coast";

	public static final String EOL_NORTH_URI = "eolienne-north";
	public static final String EOL_SOUTH_URI = "eolienne-south";
	public static final String EOL_COAST_URI = "eolienne-coast";
	public static final String EOL_BACKUP_URI = "eolienne-backup";

	// Channels
	public static final String WIND_NORTH = "wind-north";
	public static final String WIND_SOUTH = "wind-south";
	public static final String WIND_COAST = "wind-coast";
	public static final String ALERTS = "alerts";

	public CVMTimed() throws Exception {
		super();
	}

	@Override
	public void deploy() throws Exception {
		long current = System.currentTimeMillis();
		long unixEpochStartTimeInNanos = TimeUnit.MILLISECONDS.toNanos(current + DELAY_TO_START);
		Instant startInstant = Instant.parse(START_INSTANT);

		TestScenario scenario = testScenario();

		// Broker
		String uriBroker = AbstractComponent.createComponent(Broker.class.getCanonicalName(), new Object[] {5, 10});
		assert this.isDeployedComponent(uriBroker);
		System.out.println("Broker passed");

		// Admin PREMIUM
		String uri = AbstractComponent.createComponent(Administrator.class.getCanonicalName(),
				new Object[] { ADMIN_URI, scenario, 0, 0 });
		assert ADMIN_URI.equals(uri);
		System.out.println("Administrator passed");

		// Manager STANDARD
		uri = AbstractComponent.createComponent(Manager.class.getCanonicalName(),
				new Object[] { MANAGER_URI, scenario, 0, 1 });
		assert MANAGER_URI.equals(uri);
		System.out.println("StandardManager passed");

		// Eoliennes (filtres différents, dont multi-filtre)
		AbstractComponent.createComponent(Eolienne.class.getCanonicalName(),
				new Object[] { EOL_NORTH_URI, scenario, "E-NORTH", "NORTH", WIND_NORTH, ALERTS, 1, 3, 0 });
		AbstractComponent.createComponent(Eolienne.class.getCanonicalName(),
				new Object[] { EOL_SOUTH_URI, scenario, "E-SOUTH", "SOUTH", WIND_SOUTH, ALERTS, 2, 3, 1 });
		AbstractComponent.createComponent(Eolienne.class.getCanonicalName(),
				new Object[] { EOL_COAST_URI, scenario, "E-COAST", "COAST", WIND_COAST, ALERTS, 3, 3, 2 });
		AbstractComponent.createComponent(Eolienne.class.getCanonicalName(),
				new Object[] { EOL_BACKUP_URI, scenario, "E-BACKUP", "NORTH", WIND_NORTH, ALERTS, 0, 3, 3 });

		// MeteoStations (données différentes)
		AbstractComponent.createComponent(MeteoStation.class.getCanonicalName(),
				new Object[] { MS_NORTH_URI, scenario, "S-N1", "NORTH", WIND_NORTH, 1, 1 });
		AbstractComponent.createComponent(MeteoStation.class.getCanonicalName(),
				new Object[] { MS_SOUTH_URI, scenario, "S-S1", "SOUTH", WIND_SOUTH, 1, 2 });
		AbstractComponent.createComponent(MeteoStation.class.getCanonicalName(),
				new Object[] { MS_COAST_URI, scenario, "S-C1", "COAST", WIND_COAST, 1, 3 });

		// MeteoOffices (alertes différentes)
		AbstractComponent.createComponent(MeteoOffice.class.getCanonicalName(),
				new Object[] { MO_NORTH_URI, scenario, "O-N", "NORTH", ALERTS, 2, 1 });
		AbstractComponent.createComponent(MeteoOffice.class.getCanonicalName(),
				new Object[] { MO_COAST_URI, scenario, "O-C", "COAST", ALERTS, 2, 2 });

		// Clock server
		AbstractComponent.createComponent(ClocksServer.class.getCanonicalName(),
				new Object[] { CLOCK_URI, unixEpochStartTimeInNanos, startInstant, ACCELERATION_FACTOR });

		super.deploy();
	}

	public static void main(String[] args) {
		try {
			VerboseException.VERBOSE = true;
			VerboseException.PRINT_STACK_TRACE = false;

			CVMTimed cvm = new CVMTimed();
			cvm.startStandardLifeCycle(48000); //EXECUTION_DURATION
			Thread.sleep(END_SLEEP_DURATION);
			System.exit(0);
		} catch (Throwable e) {
			e.printStackTrace();
		}
	}

	public static TestScenario testScenario() throws VerboseException {
		Instant start = Instant.parse(START_INSTANT);
		Instant end = Instant.parse(END_INSTANT);

		// Admin
		Instant tAdminReg = start.plusSeconds(5 * 60); // +5 min
		Instant tAdminPlug = start.plusSeconds(10 * 60); // +10 min
		Instant tAdminCreate = start.plusSeconds(15 * 60); // +15 min

		// Manager
		Instant tManagerReg = start.plusSeconds(20 * 60); // +20 min
		Instant tManagerPlug = start.plusSeconds(25 * 60); // +25 min
		Instant tManagerQuota = start.plusSeconds(30 * 60); // +30 min
		Instant tManagerDestroy = start.plusSeconds(35 * 60); // +35 min

		// Eoliennes
		Instant tEolReg = start.plusSeconds(40 * 60); // +40 min
		Instant tEolSub = start.plusSeconds(45 * 60); // +45 min

		// Stations météo
		Instant tStationsReg = start.plusSeconds(50 * 60); // +50 min
		Instant tStationsPlug = start.plusSeconds(55 * 60); // +55 min

		// Offices météo
		Instant tOfficeReg = start.plusSeconds(60 * 60); // +60 min
		Instant tOfficePlug = start.plusSeconds(65 * 60); // +65 min

		// Vents
		Instant tWind1 = start.plusSeconds(70 * 60);
		Instant tWind2 = start.plusSeconds(75 * 60);
		Instant tWind3 = start.plusSeconds(80 * 60);
		Instant tWindAfterRed = start.plusSeconds(90 * 60);

		// Alertes
		Instant tOrange = start.plusSeconds(85 * 60);
		Instant tRed = start.plusSeconds(90 * 60);

		// Destruction de canaux
		Instant tAdminDestroyManagerChannel = start.plusSeconds(95 * 60);
		Instant tAdminDestroyCoast = start.plusSeconds(100 * 60);
		Instant tCoastPublishAfterDestroy = start.plusSeconds(105 * 60);

		return new TestScenario(CLOCK_URI, start, end, new TestStepI[] {

				new TestStep(CLOCK_URI, ADMIN_URI, tAdminReg, owner -> ((Administrator) owner).doRegisterPremium()),
				new TestStep(CLOCK_URI, ADMIN_URI, tAdminPlug,
						owner -> ((Administrator) owner).doInstallPrivilegedPlugin()),
				new TestStep(CLOCK_URI, ADMIN_URI, tAdminCreate, owner -> {
					Administrator a = (Administrator) owner;
					a.doCreateChannel(WIND_NORTH);
					a.doCreateChannel(WIND_SOUTH);
					a.doCreateChannel(WIND_COAST);
					a.doCreateChannel(ALERTS);
				}),

				new TestStep(CLOCK_URI, MANAGER_URI, tManagerReg, owner -> ((Manager) owner).doRegisterStandard()),
				new TestStep(CLOCK_URI, MANAGER_URI, tManagerPlug,
						owner -> ((Manager) owner).doInstallPrivilegedPlugin()),
				new TestStep(CLOCK_URI, MANAGER_URI, tManagerQuota,
						owner -> ((Manager) owner).doCreateUntilQuota("std-extra-", 7)),
				new TestStep(CLOCK_URI, MANAGER_URI, tManagerDestroy,
						owner -> ((Manager) owner).doDestroyChannel("std-extra-1")),

				new TestStep(CLOCK_URI, EOL_NORTH_URI, tEolReg, owner -> ((Eolienne) owner).doRegisterFree()),
				new TestStep(CLOCK_URI, EOL_NORTH_URI, tEolSub, owner -> ((Eolienne) owner).doSubscribe()),
				new TestStep(CLOCK_URI, EOL_SOUTH_URI, tEolReg, owner -> ((Eolienne) owner).doRegisterFree()),
				new TestStep(CLOCK_URI, EOL_SOUTH_URI, tEolSub, owner -> ((Eolienne) owner).doSubscribe()),
				new TestStep(CLOCK_URI, EOL_COAST_URI, tEolReg, owner -> ((Eolienne) owner).doRegisterFree()),
				new TestStep(CLOCK_URI, EOL_COAST_URI, tEolSub, owner -> ((Eolienne) owner).doSubscribe()),
				new TestStep(CLOCK_URI, EOL_BACKUP_URI, tEolReg, owner -> ((Eolienne) owner).doRegisterFree()),
				new TestStep(CLOCK_URI, EOL_BACKUP_URI, tEolSub, owner -> ((Eolienne) owner).doSubscribe()),

				new TestStep(CLOCK_URI, MS_NORTH_URI, tStationsReg, owner -> ((MeteoStation) owner).doRegisterFree()),
				new TestStep(CLOCK_URI, MS_NORTH_URI, tStationsPlug,
						owner -> ((MeteoStation) owner).doInstallPublishingPlugin()),
				new TestStep(CLOCK_URI, MS_SOUTH_URI, tStationsReg, owner -> ((MeteoStation) owner).doRegisterFree()),
				new TestStep(CLOCK_URI, MS_SOUTH_URI, tStationsPlug,
						owner -> ((MeteoStation) owner).doInstallPublishingPlugin()),
				new TestStep(CLOCK_URI, MS_COAST_URI, tStationsReg, owner -> ((MeteoStation) owner).doRegisterFree()),
				new TestStep(CLOCK_URI, MS_COAST_URI, tStationsPlug,
						owner -> ((MeteoStation) owner).doInstallPublishingPlugin()),

				new TestStep(CLOCK_URI, MO_NORTH_URI, tOfficeReg, owner -> ((MeteoOffice) owner).doRegisterFree()),
				new TestStep(CLOCK_URI, MO_NORTH_URI, tOfficePlug,
						owner -> ((MeteoOffice) owner).doInstallPublishingPlugin()),
				new TestStep(CLOCK_URI, MO_COAST_URI, tOfficeReg, owner -> ((MeteoOffice) owner).doRegisterFree()),
				new TestStep(CLOCK_URI, MO_COAST_URI, tOfficePlug,
						owner -> ((MeteoOffice) owner).doInstallPublishingPlugin()),

				new TestStep(CLOCK_URI, MS_NORTH_URI, tWind1,
						owner -> ((MeteoStation) owner).doPublishWind(10.0, 20.0, 14.0)),
				new TestStep(CLOCK_URI, MS_SOUTH_URI, tWind1,
						owner -> ((MeteoStation) owner).doPublishWind(9.0, 120.0, 11.0)),
				new TestStep(CLOCK_URI, MS_COAST_URI, tWind1,
						owner -> ((MeteoStation) owner).doPublishWind(22.0, 260.0, 40.0)),

				new TestStep(CLOCK_URI, MS_NORTH_URI, tWind2,
						owner -> ((MeteoStation) owner).doPublishWind(18.0, 15.0, 22.0)),
				new TestStep(CLOCK_URI, MS_SOUTH_URI, tWind2,
						owner -> ((MeteoStation) owner).doPublishWind(7.0, 250.0, 9.0)),
				new TestStep(CLOCK_URI, MS_COAST_URI, tWind2,
						owner -> ((MeteoStation) owner).doPublishWind(12.0, 280.0, 18.0)),

				new TestStep(CLOCK_URI, MS_NORTH_URI, tWind3,
						owner -> ((MeteoStation) owner).doPublishWind(16.0, 40.0, 19.0)),
				new TestStep(CLOCK_URI, MS_SOUTH_URI, tWind3,
						owner -> ((MeteoStation) owner).doPublishWind(10.0, 150.0, 13.0)),

				new TestStep(CLOCK_URI, MO_COAST_URI, tOrange,
						owner -> ((MeteoOffice) owner).doPublishAlert(MeteoAlertI.AlertType.FLOODING,
								MeteoAlertI.Level.ORANGE, 45)),
				new TestStep(CLOCK_URI, MO_NORTH_URI, tRed,
						owner -> ((MeteoOffice) owner).doPublishAlert(MeteoAlertI.AlertType.STORM,
								MeteoAlertI.Level.RED, 60)),

				new TestStep(CLOCK_URI, MS_NORTH_URI, tWindAfterRed,
						owner -> ((MeteoStation) owner).doPublishWind(20.0, 10.0, 28.0)),

				new TestStep(CLOCK_URI, ADMIN_URI, tAdminDestroyManagerChannel,
						owner -> ((Administrator) owner).doDestroyChannelNow("std-extra-2")),
				new TestStep(CLOCK_URI, ADMIN_URI, tAdminDestroyCoast,
						owner -> ((Administrator) owner).doDestroyChannelNow(WIND_COAST)),

				new TestStep(CLOCK_URI, MS_COAST_URI, tCoastPublishAfterDestroy,
						owner -> ((MeteoStation) owner).doPublishWind(25.0, 270.0, 45.0)) });
	}
}