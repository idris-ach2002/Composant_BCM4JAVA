package fr.sorbonne_u.cps.meteo.composants.office;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Hashtable;
import java.util.concurrent.atomic.AtomicInteger;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.components.interfaces.OfferedCI;
import fr.sorbonne_u.components.tasks_management.connection.AbnormalTerminationNotificationInboundPort;
import fr.sorbonne_u.components.tasks_management.interfaces.AbnormalTerminationNotificationCI;
import fr.sorbonne_u.components.tasks_management.interfaces.AbnormalTerminationNotificationImplI;
import fr.sorbonne_u.components.utils.tests.TestScenario;
import fr.sorbonne_u.cps.meteo.interfaces.MeteoAlertI;
import fr.sorbonne_u.cps.meteo.interfaces.RegionI;
import fr.sorbonne_u.cps.meteo.system.MeteoAlert;
import fr.sorbonne_u.cps.meteo.system.MeteoMessageProperties;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.PublishingPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBrokerPortURIs;
import fr.sorbonne_u.cps.pubsub.system.Message;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

@OfferedInterfaces(offered = { AbnormalTerminationNotificationCI.class })
public class MeteoOffice extends AbstractComponent implements AbnormalTerminationNotificationImplI {
	public static final int NB_THREADS = 2;
	public static final int NB_SCHEDULABLE_THREADS = 2;

	private static final AtomicInteger compteur = new AtomicInteger(0);

	protected static final String REG_PLUGIN_URI = "meteo-office-registration-plugin";
	protected static final String REC_PLUGIN_URI = "meteo-office-receiving-plugin";
	protected static final String PUB_PLUGIN_URI = "meteo-office-publication-plugin";

	private int getNextValue() { return compteur.incrementAndGet(); }

	protected final TestScenario testScenario;
	protected final String officeId;
	protected final String region;
	protected final String alertChannel;

	protected RegistrationPlugin regPlugin;
	protected ReceivingPlugin receivingPlugin;
	protected PublishingPlugin pubPlugin;
	protected final AbnormalTerminationNotificationInboundPort notificationInboundPort;

	protected MeteoOffice() throws Exception {
		super(NB_THREADS, 0);
		this.testScenario = null;
		this.officeId = "O-" + getNextValue();
		this.region = "GENERIC";
		this.alertChannel = "channel1";
		this.notificationInboundPort = new AbnormalTerminationNotificationInboundPort(this);
		this.notificationInboundPort.publishPort();

		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + officeId + ">" );
		this.getTracer().setRelativePosition(2, 0);
		this.toggleTracing();
	}

	protected MeteoOffice(String reflectionInboundPortURI, TestScenario testScenario, String officeId, String region,
			String alertChannel, int wx, int wy) throws Exception {
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		this.testScenario = testScenario;
		this.officeId = officeId;
		this.region = region;
		this.alertChannel = alertChannel;
		this.notificationInboundPort = new AbnormalTerminationNotificationInboundPort(this);
		this.notificationInboundPort.publishPort();

		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + officeId + "> " + reflectionInboundPortURI);
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	private void installBasePluginsIfNeeded() throws Exception {
		if (this.regPlugin == null) {
			this.regPlugin = new RegistrationPlugin();
			this.regPlugin.setBrokerRegistrationInboundURI(DistributedBrokerPortURIs.localRegistrationPortURI());
			this.regPlugin.setPluginURI(REG_PLUGIN_URI);
			this.installPlugin(this.regPlugin);
		}
		if (this.receivingPlugin == null) {
			this.receivingPlugin = new ReceivingPlugin();
			this.receivingPlugin.setPluginURI(REC_PLUGIN_URI);
			this.installPlugin(this.receivingPlugin);
		}
		this.regPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.receivingPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());
	}

	private MessageI makeAlertMessage(MeteoAlertI.AlertType type, MeteoAlertI.Level level, long durationMinutes) {
		RegionI dummyRegion = new RegionI() {
			private static final long serialVersionUID = 1L;
			@Override public boolean in(fr.sorbonne_u.cps.meteo.interfaces.PositionI p) { return true; }
			@Override public String toString() { return region; }
		};

		MeteoAlertI alert = new MeteoAlert(
				type,
				level,
				new RegionI[] { dummyRegion },
				Instant.now(),
				Duration.ofMinutes(durationMinutes));

		Hashtable<String, java.io.Serializable> props = new Hashtable<String, java.io.Serializable>();
		props.put(MeteoMessageProperties.KIND, MeteoMessageProperties.ALERT_KIND);
		props.put(MeteoMessageProperties.OFFICE_ID, this.officeId);
		props.put(MeteoMessageProperties.REGION, this.region);
		props.put(MeteoMessageProperties.LEVEL, level);
		props.put(MeteoMessageProperties.ALERT_TYPE, type);

		return new Message((java.io.Serializable) alert, props, Instant.now());
	}

	@Override
	public synchronized void execute() throws Exception {
		super.execute();
		installBasePluginsIfNeeded();

		if (this.testScenario != null) {
			this.initialiseClock(ClocksServer.STANDARD_INBOUNDPORT_URI, this.testScenario.getClockURI());
			this.executeTestScenario(this.testScenario);
			return;
		}

		this.regPlugin.register(RegistrationClass.FREE);
		String brokerPubURI = this.regPlugin.getBrokerPublishingInboundURI();

		this.pubPlugin = new PublishingPlugin();
		this.pubPlugin.setPluginURI(PUB_PLUGIN_URI);
		this.pubPlugin.setBrokerPublishingInboundURI(brokerPubURI);
		this.pubPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.pubPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());
		this.pubPlugin.setAbnormalTerminationNotificationInboundPortURI(this.notificationInboundPort.getPortURI());
		this.installPlugin(this.pubPlugin);

		Thread.sleep(2500);
		doPublishAlert(MeteoAlertI.AlertType.STORM, MeteoAlertI.Level.ORANGE, 30);
		Thread.sleep(1500);
	}

	public void doRegisterFree() {
		try {
			this.regPlugin.register(RegistrationClass.FREE);
			this.traceMessage("[" + officeId + "] registered FREE, brokerPubURI=" + this.regPlugin.getBrokerPublishingInboundURI() + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] register FREE failed: " + e + "\n");
		}
	}

	public void doInstallPublishingPlugin() {
		try {
			String brokerPubURI = this.regPlugin.getBrokerPublishingInboundURI();
			this.pubPlugin = new PublishingPlugin();
			this.pubPlugin.setPluginURI(PUB_PLUGIN_URI);
			this.pubPlugin.setBrokerPublishingInboundURI(brokerPubURI);
			this.pubPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
			this.pubPlugin.setRegistrationServicesReference(this.regPlugin.getRegistrationServicesReference());
			this.pubPlugin.setAbnormalTerminationNotificationInboundPortURI(this.notificationInboundPort.getPortURI());
			this.installPlugin(this.pubPlugin);
			this.traceMessage("[" + officeId + "] PublishingPlugin installed (channel=" + alertChannel + ")");
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] install PublishingPlugin failed: " + e + "\n");
		}
	}

	public void doPublishAlert(MeteoAlertI.AlertType type, MeteoAlertI.Level level, long durationMinutes) {
		try {
			MessageI msg = makeAlertMessage(type, level, durationMinutes);
			this.traceMessage("[" + officeId + "] publish alert on " + alertChannel
					+ " level=" + level + " type=" + type + " durationMin=" + durationMinutes + "\n");
			this.pubPlugin.publish(this.alertChannel, msg);
		} catch (UnknownChannelException e) {
			this.traceMessage("[" + officeId + "] publish refused (UnknownChannel): " + alertChannel + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] publish failed: " + e + "\n");
		}
	}

	public void doPublishAlertBurst(MeteoAlertI.AlertType[] types, MeteoAlertI.Level[] levels, long[] durationMinutes) {
		try {
			ArrayList<MessageI> messages = new ArrayList<MessageI>();
			int n = Math.min(types.length, Math.min(levels.length, durationMinutes.length));
			for (int i = 0; i < n; i++) {
				messages.add(makeAlertMessage(types[i], levels[i], durationMinutes[i]));
			}
			this.traceMessage("[" + officeId + "] publish ALERT BURST on " + alertChannel + " size=" + messages.size() + "\n");
			this.pubPlugin.publish(this.alertChannel, messages);
		} catch (UnknownChannelException e) {
			this.traceMessage("[" + officeId + "] burst refused (UnknownChannel): " + alertChannel + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] burst publish failed: " + e + "\n");
		}
	}

	public void doAsyncPublishAlertAndNotify(MeteoAlertI.AlertType type, MeteoAlertI.Level level, long durationMinutes) {
		try {
			MessageI msg = makeAlertMessage(type, level, durationMinutes);
			this.traceMessage("[" + officeId + "] async publish+notify alert on " + alertChannel + " level=" + level + "\n");
			this.pubPlugin.asyncPublishAndNotify(this.alertChannel, msg);
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] async alert publish call failed locally: " + e + "\n");
		}
	}

	@Override
	public void notifyAbnormalTermination(
			Class<? extends OfferedCI> offeredInterface,
			String inboundPortURI,
			String serviceName,
			Serializable[] actualParameters,
			Throwable t) throws Exception {
		this.traceMessage("[" + officeId + "] abnormal termination notified by " + serviceName + ": " + t + "\n");
	}

	@Override
	public synchronized void finalise() throws Exception {
		try { if (this.isInstalled(PUB_PLUGIN_URI)) this.uninstallPlugin(PUB_PLUGIN_URI); } catch (Exception ignore) {}
		try { if (this.isInstalled(REC_PLUGIN_URI)) this.uninstallPlugin(REC_PLUGIN_URI); } catch (Exception ignore) {}
		try { if (this.isInstalled(REG_PLUGIN_URI)) this.uninstallPlugin(REG_PLUGIN_URI); } catch (Exception ignore) {}
		super.finalise();
	}

	@Override
	public synchronized void shutdown() throws ComponentShutdownException {
		try {
			if (this.notificationInboundPort != null && this.notificationInboundPort.isPublished()) {
				this.notificationInboundPort.unpublishPort();
			}
		} catch (Exception e) {
			throw new ComponentShutdownException(e);
		}
		super.shutdown();
	}

	
	public void asyncReceiveFromBroker(String channel, MessageI message) {
		this.traceMessage("[ASYNC-IN] owner=" + this.getClass().getSimpleName()
				+ " channel=" + channel + " one message\n");
		if (this.receivingPlugin == null) {
			this.traceMessage("[ASYNC-IN] receivingPlugin == null, message dropped on channel " + channel + "\n");
			return;
		}
		this.receivingPlugin.receive(channel, message);
	}

	
	public void asyncReceiveFromBroker(String channel, MessageI[] messages) {
		int n = messages == null ? 0 : messages.length;
		this.traceMessage("[ASYNC-IN] owner=" + this.getClass().getSimpleName()
				+ " channel=" + channel + " batch=" + n + "\n");
		if (this.receivingPlugin == null) {
			this.traceMessage("[ASYNC-IN] receivingPlugin == null, batch dropped on channel " + channel + "\n");
			return;
		}
		this.receivingPlugin.receive(channel, messages);
	}

}
