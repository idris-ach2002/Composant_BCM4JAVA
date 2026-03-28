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

/**
 * Scénario temporisé renforcé pour l'audit 2.
 *
 * Il met à l'épreuve :
 * - la création/destruction des canaux par clients privilégiés ;
 * - le quota STANDARD ;
 * - plusieurs publications simultanées ;
 * - la réception avancée (Future, wait avec timeout, FIFO entre attentes) ;
 * - la modification dynamique de filtres ;
 * - unsubscribe/resubscribe ;
 * - les alertes ORANGE/RED ;
 * - la notification asynchrone d'exception après destruction d'un canal.
 */
public class CVMTimed extends AbstractCVM {

	public static final String CLOCK_URI = "meteo-test-clock";
	public static final String START_INSTANT = "2026-02-24T09:00:00.00Z";
	public static final String END_INSTANT   = "2026-02-24T09:03:20.00Z";

	public static final long DELAY_TO_START = 4000L;
	public static final long END_SLEEP_DURATION = 8000L;
	public static final double ACCELERATION_FACTOR = 10.0;

	public static final long EXECUTION_DURATION =
			(long) (DELAY_TO_START + 1000L +
			((Instant.parse(END_INSTANT).toEpochMilli() - Instant.parse(START_INSTANT).toEpochMilli())
					/ ACCELERATION_FACTOR));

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
				new Object[] { EOL_NORTH_URI, scenario, "E-NORTH", "NORTH", WIND_NORTH, ALERTS, 0, 3, 0 });
		AbstractComponent.createComponent(Eolienne.class.getCanonicalName(),
				new Object[] { EOL_SOUTH_URI, scenario, "E-SOUTH", "SOUTH", WIND_SOUTH, ALERTS, 1, 3, 1 });
		AbstractComponent.createComponent(Eolienne.class.getCanonicalName(),
				new Object[] { EOL_COAST_URI, scenario, "E-COAST", "COAST", WIND_COAST, ALERTS, 2, 3, 2 });
		AbstractComponent.createComponent(Eolienne.class.getCanonicalName(),
				new Object[] { EOL_BACKUP_URI, scenario, "E-BACKUP", "NORTH", WIND_NORTH, ALERTS, 3, 3, 3 });

		AbstractComponent.createComponent(MeteoStation.class.getCanonicalName(),
				new Object[] { MS_NORTH_URI, scenario, "S-N1", "NORTH", WIND_NORTH, 1, 1 });
		AbstractComponent.createComponent(MeteoStation.class.getCanonicalName(),
				new Object[] { MS_SOUTH_URI, scenario, "S-S1", "SOUTH", WIND_SOUTH, 1, 2 });
		AbstractComponent.createComponent(MeteoStation.class.getCanonicalName(),
				new Object[] { MS_COAST_URI, scenario, "S-C1", "COAST", WIND_COAST, 1, 3 });

		AbstractComponent.createComponent(MeteoOffice.class.getCanonicalName(),
				new Object[] { MO_NORTH_URI, scenario, "O-N", "NORTH", ALERTS, 2, 1 });
		AbstractComponent.createComponent(MeteoOffice.class.getCanonicalName(),
				new Object[] { MO_COAST_URI, scenario, "O-C", "COAST", ALERTS, 2, 2 });

		AbstractComponent.createComponent(
				ClocksServer.class.getCanonicalName(),
				new Object[] { CLOCK_URI, unixEpochStartTimeInNanos, startInstant, ACCELERATION_FACTOR });

		super.deploy();
	}

	public static void main(String[] args) {
		try {
			VerboseException.VERBOSE = true;
			VerboseException.PRINT_STACK_TRACE = false;

			CVMTimed cvm = new CVMTimed();
			cvm.startStandardLifeCycle(4000000);
			Thread.sleep(END_SLEEP_DURATION);
			System.exit(0);
		} catch (Throwable e) {
			e.printStackTrace();
		}
	}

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
		Instant tDestroyCoast = start.plusSeconds(86);
		Instant tAsyncNotifyAfterDestroy = start.plusSeconds(88);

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

					// register
					new TestStep(CLOCK_URI, EOL_NORTH_URI, tEolReg,
							owner -> ((Eolienne) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, EOL_SOUTH_URI, tEolReg,
							owner -> ((Eolienne) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, EOL_COAST_URI, tEolReg,
							owner -> ((Eolienne) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, EOL_BACKUP_URI, tEolReg,
							owner -> ((Eolienne) owner).doRegisterFree()),
					
					// Subscribe
					new TestStep(CLOCK_URI, EOL_NORTH_URI, tEolSub,
							owner -> ((Eolienne) owner).doSubscribe()),
					new TestStep(CLOCK_URI, EOL_SOUTH_URI, tEolSub,
							owner -> ((Eolienne) owner).doSubscribe()),
					new TestStep(CLOCK_URI, EOL_COAST_URI, tEolSub,
							owner -> ((Eolienne) owner).doSubscribe()),
					new TestStep(CLOCK_URI, EOL_BACKUP_URI, tEolSub,
							owner -> ((Eolienne) owner).doSubscribe()),
					
					// Eolienne backup attend de compléter deux réservation (pas bloquant)
					new TestStep(CLOCK_URI, EOL_BACKUP_URI, tBackupArmFuture1,
							owner -> ((Eolienne) owner).doArmWindFuture()),
					new TestStep(CLOCK_URI, EOL_BACKUP_URI, tBackupArmFuture2,
							owner -> ((Eolienne) owner).doArmWindFuture()),
					
					// Eolienne coast attend de compléter sa réservation sous un certain timeout (pas bloquant)
					new TestStep(CLOCK_URI, EOL_COAST_URI, tCoastTimedWait,
							owner -> ((Eolienne) owner).doWaitForAlertTimeout(3000)),
					
					// Meteo stations register + installe publisgingPlugin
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
					
					// Meteo office register + installe publisgingPlugin
					new TestStep(CLOCK_URI, MO_NORTH_URI, tOfficesReg,
							owner -> ((MeteoOffice) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, MO_COAST_URI, tOfficesReg,
							owner -> ((MeteoOffice) owner).doRegisterFree()),
					new TestStep(CLOCK_URI, MO_NORTH_URI, tOfficesPlug,
							owner -> ((MeteoOffice) owner).doInstallPublishingPlugin()),
					new TestStep(CLOCK_URI, MO_COAST_URI, tOfficesPlug,
							owner -> ((MeteoOffice) owner).doInstallPublishingPlugin()),
					
					
					//===================== First wave =================

					// Les 3 Meteo stations envoient des infos sur le vent 
					new TestStep(CLOCK_URI, MS_NORTH_URI, tWave1,
							owner -> ((MeteoStation) owner).doPublishBurst(new double[][] {
								{ 10.0, 20.0, 14.0 },
								{ 18.0, 15.0, 22.0 },
								{ 24.0, 5.0, 38.0 }
							})),
					new TestStep(CLOCK_URI, MS_SOUTH_URI, tWave1,
							owner -> ((MeteoStation) owner).doPublishBurst(new double[][] {
								{ 9.0, 120.0, 11.0 },
								{ 7.0, 250.0, 9.0 },
								{ 10.0, 150.0, 13.0 }
							})),
					new TestStep(CLOCK_URI, MS_COAST_URI, tWave1,
							owner -> ((MeteoStation) owner).doPublishBurst(new double[][] {
								{ 22.0, 260.0, 40.0 },
								{ 12.0, 280.0, 18.0 },
								{ 25.0, 270.0, 45.0 }
							})),
					
					// Eolienne backup vérifie que aux moins une de ses résevations soient complétées
					new TestStep(CLOCK_URI, EOL_BACKUP_URI, tCheckFuture,
							owner -> ((Eolienne) owner).doCheckWindFuture()),
					
					// Eolienne North modifie son filtre on passe vers des condition extrême du vent speed >= 20 force >= 35
					new TestStep(CLOCK_URI, EOL_NORTH_URI, tSwitchFilter,
							owner -> ((Eolienne) owner).doSwitchToExtremeWindFilter()),
					
					
					//===================== Second wave =================
					
					// La meteo satations de north renvoie des infos sur le vent  
					new TestStep(CLOCK_URI, MS_NORTH_URI, tWave2,
							owner -> ((MeteoStation) owner).doPublishBurst(new double[][] {
								{ 16.0, 40.0, 19.0 },
								{ 20.0, 10.0, 28.0 },
								{ 23.0, 2.0, 37.0 }
							})),

					// Eolienne South désabonne 
					new TestStep(CLOCK_URI, EOL_SOUTH_URI, tSouthUnsub,
							owner -> ((Eolienne) owner).doUnsubscribeWind()),
					

					//===================== third wave =================
					
					// La meteo satations de south renvoie des infos sur le vent  mais 
					// éolienne south ne les recoit pas entre le désabonnement et le réabonnement 
					new TestStep(CLOCK_URI, MS_SOUTH_URI, tWave3,
							owner -> ((MeteoStation) owner).doPublishBurst(new double[][] {
								{ 12.0, 140.0, 16.0 },
								{ 15.0, 170.0, 20.0 }
							})),
					
					// Eolienne South réabonne 
					new TestStep(CLOCK_URI, EOL_SOUTH_URI, tSouthResub,
							owner -> ((Eolienne) owner).doResubscribeWind()),
					
					//===================== Fourth wave =================
					// La meteo satations de south renvoie des infos sur le vent
					new TestStep(CLOCK_URI, MS_SOUTH_URI, tWave4,
							owner -> ((MeteoStation) owner).doPublishBurst(new double[][] {
								{ 13.0, 150.0, 18.0 },
								{ 11.0, 100.0, 14.0 }
							})),
					
					// Meteo office north et coast envoient des alertes oranges
					new TestStep(CLOCK_URI, MO_COAST_URI, tOrangeAlerts,
							owner -> ((MeteoOffice) owner).doPublishAlert(MeteoAlertI.AlertType.FLOODING,
									MeteoAlertI.Level.ORANGE, 45)),
					new TestStep(CLOCK_URI, MO_NORTH_URI, tOrangeAlerts,
							owner -> ((MeteoOffice) owner).doPublishAlert(MeteoAlertI.AlertType.STORM,
									MeteoAlertI.Level.ORANGE, 30)),
					
					// Meteo office north envoie des alerte rouge
					new TestStep(CLOCK_URI, MO_NORTH_URI, tRedAlert,
							owner -> ((MeteoOffice) owner).doPublishAlert(MeteoAlertI.AlertType.STORM,
									MeteoAlertI.Level.RED, 60)),
					
					// Meteo station north envoie des infos sur le vent après l'alerte rouge
					new TestStep(CLOCK_URI, MS_NORTH_URI, tAfterRedWave,
							owner -> ((MeteoStation) owner).doPublishBurst(new double[][] {
								{ 22.0, 10.0, 32.0 },
								{ 26.0, 8.0, 40.0 }
							})),
					// admin tente de détruire le channel wind-coast en mode instantané
					new TestStep(CLOCK_URI, ADMIN_URI, tDestroyCoast,
							owner -> ((Administrator) owner).doDestroyChannelNow(WIND_COAST)),
					
					// Meteo station coast essaie d'envoyer des infos sur le vent sur le canal supprimé en instantané
					new TestStep(CLOCK_URI, MS_COAST_URI, tAsyncNotifyAfterDestroy,
							owner -> ((MeteoStation) owner).doAsyncPublishBurstAndNotify(new double[][] {
								{ 29.0, 255.0, 52.0 }
							}))
				});
	}
}
