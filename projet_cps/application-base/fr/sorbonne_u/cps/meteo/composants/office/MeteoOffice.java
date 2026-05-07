package fr.sorbonne_u.cps.meteo.composants.office;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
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
import fr.sorbonne_u.cps.meteo.system.MeteoAlertMessage;
import fr.sorbonne_u.cps.meteo.system.MeteoRegion;
import fr.sorbonne_u.cps.meteo.system.OfficeIdentifier;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.plugins.PublishingPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.RegistrationPlugin;
import fr.sorbonne_u.cps.pubsub.plugins.client.ReceivingPlugin;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBrokerPortURIs;
import fr.sorbonne_u.utils.aclocks.ClocksServer;

/**
 * The class <code>MeteoOffice</code> documents the role played by this type
 * in the CPS component-based publish/subscribe application.
 *
 * <p><strong>Description</strong></p>
 *
 * <p>This type is part of the documented project sources and follows the
 * contract-oriented documentation style used by the provided interfaces.</p>
 *
 * <p><strong>Implementation Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no implementation invariant.
 * </pre>
 *
 * <p><strong>Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no invariant.
 * </pre>
 */
@OfferedInterfaces(offered = { AbnormalTerminationNotificationCI.class })
public class MeteoOffice extends AbstractComponent implements AbnormalTerminationNotificationImplI {
	/**
	 * Attribute storing the nb threads associated with this instance.
	 */
	public static final int NB_THREADS = 2;
	/**
	 * Attribute storing the nb schedulable threads associated with this instance.
	 */
	public static final int NB_SCHEDULABLE_THREADS = 2;

	/**
	 * Attribute storing the counter associated with this instance.
	 */
	private static final AtomicInteger COUNTER = new AtomicInteger(0);

	/**
	 * Attribute storing the reg plugin uri associated with this instance.
	 */
	protected static final String REG_PLUGIN_URI = "meteo-office-registration-plugin";
	/**
	 * Attribute storing the rec plugin uri associated with this instance.
	 */
	protected static final String REC_PLUGIN_URI = "meteo-office-receiving-plugin";
	/**
	 * Attribute storing the pub plugin uri associated with this instance.
	 */
	protected static final String PUB_PLUGIN_URI = "meteo-office-publication-plugin";

	/**
	 * Attribute storing the test scenario associated with this instance.
	 */
	protected final TestScenario testScenario;
	/**
	 * Attribute storing the office id associated with this instance.
	 */
	protected final OfficeIdentifier officeId;
	/**
	 * Attribute storing the region associated with this instance.
	 */
	protected final MeteoRegion region;
	/**
	 * Attribute storing the alert channel associated with this instance.
	 */
	protected final String alertChannel;

	/**
	 * Attribute storing the reg plugin associated with this instance.
	 */
	protected RegistrationPlugin regPlugin;
	/**
	 * Attribute storing the receiving plugin associated with this instance.
	 */
	protected ReceivingPlugin receivingPlugin;
	/**
	 * Attribute storing the pub plugin associated with this instance.
	 */
	protected PublishingPlugin pubPlugin;
	/**
	 * Attribute storing the notification inbound port associated with this instance.
	 */
	protected final AbnormalTerminationNotificationInboundPort notificationInboundPort;

	/**
	 * Create an instance of <code>MeteoOffice</code>.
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
	protected MeteoOffice() throws Exception {
		super(NB_THREADS, 0);
		this.testScenario = null;
		this.officeId = OfficeIdentifier.of("O-" + COUNTER.incrementAndGet());
		this.region = MeteoRegion.GENERIC;
		this.alertChannel = "channel1";
		this.notificationInboundPort = new AbnormalTerminationNotificationInboundPort(this);
		this.notificationInboundPort.publishPort();
		this.configureTracer(2, 0);
	}

	/**
	 * Create an instance of <code>MeteoOffice</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	the reflection inbound port uri used by this operation.
	 * @param testScenario	the test scenario used by this operation.
	 * @param officeId	the office id used by this operation.
	 * @param region	the region used by this operation.
	 * @param alertChannel	the alert channel used by this operation.
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected MeteoOffice(String reflectionInboundPortURI, TestScenario testScenario, String officeId, String region,
			String alertChannel, int wx, int wy) throws Exception {
		this(reflectionInboundPortURI, testScenario, OfficeIdentifier.of(officeId), MeteoRegion.fromString(region),
				alertChannel, wx, wy);
	}

	/**
	 * Create an instance of <code>MeteoOffice</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param reflectionInboundPortURI	the reflection inbound port uri used by this operation.
	 * @param testScenario	the test scenario used by this operation.
	 * @param officeId	the office id used by this operation.
	 * @param region	the region used by this operation.
	 * @param alertChannel	the alert channel used by this operation.
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	protected MeteoOffice(String reflectionInboundPortURI, TestScenario testScenario, OfficeIdentifier officeId,
			MeteoRegion region, String alertChannel, int wx, int wy) throws Exception {
		super(reflectionInboundPortURI, NB_THREADS, NB_SCHEDULABLE_THREADS);
		if (testScenario == null || officeId == null || region == null || alertChannel == null) {
			throw new IllegalArgumentException("office constructor arguments must be non null");
		}
		this.testScenario = testScenario;
		this.officeId = officeId;
		this.region = region;
		this.alertChannel = alertChannel;
		this.notificationInboundPort = new AbnormalTerminationNotificationInboundPort(this);
		this.notificationInboundPort.publishPort();
		this.configureTracer(wx, wy);
	}

	/**
	 * Execute the <code>configureTracer</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param wx	the wx used by this operation.
	 * @param wy	the wy used by this operation.
	 */
	private void configureTracer(int wx, int wy) {
		this.getTracer().setTitle(this.getClass().getSimpleName() + " <" + officeId + "> "
				+ this.getReflectionInboundPortURI());
		this.getTracer().setRelativePosition(wx, wy);
		this.toggleTracing();
	}

	/**
	 * Execute the <code>installBasePluginsIfNeeded</code> operation.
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
	private void installBasePluginsIfNeeded() throws Exception {
		if (this.regPlugin == null) {
			this.regPlugin = new RegistrationPlugin();
			this.regPlugin.setBrokerRegistrationInboundURI(DistributedBrokerPortURIs.localRegistrationPortURI());
			this.regPlugin.setPluginURI(REG_PLUGIN_URI + "-" + officeId.value());
			this.installPlugin(this.regPlugin);
		}
		if (this.receivingPlugin == null) {
			this.receivingPlugin = new ReceivingPlugin();
			this.receivingPlugin.setPluginURI(REC_PLUGIN_URI + "-" + officeId.value());
			this.installPlugin(this.receivingPlugin);
		}
		this.regPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
		this.receivingPlugin.setRegistrationPlugin(this.regPlugin);
	}

	/**
	 * Return the make alert message value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param type	the type used by this operation.
	 * @param level	the level used by this operation.
	 * @param durationMinutes	the duration minutes used by this operation.
	 * @return	the result produced by this operation.
	 */
	private MessageI makeAlertMessage(MeteoAlertI.AlertType type, MeteoAlertI.Level level, long durationMinutes) {
		return new MeteoAlertMessage(this.officeId, this.region, type, level, durationMinutes, Instant.now());
	}

	/**
	 * Implementation of the inherited <code>execute</code> operation.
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
	public synchronized void execute() throws Exception {
		super.execute();
		installBasePluginsIfNeeded();

		if (this.testScenario != null) {
			this.initialiseClock(ClocksServer.STANDARD_INBOUNDPORT_URI, this.testScenario.getClockURI());
			this.executeTestScenario(this.testScenario);
			return;
		}

		this.doRegisterFree();
		this.doInstallPublishingPlugin();
		Thread.sleep(2500);
		doPublishAlert(MeteoAlertI.AlertType.STORM, MeteoAlertI.Level.ORANGE, 30);
		Thread.sleep(1500);
	}

	/**
	 * Execute the <code>doRegisterFree</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	public void doRegisterFree() {
		try {
			this.regPlugin.register(RegistrationClass.FREE);
			this.traceMessage("[" + officeId + "] registered FREE, brokerPubURI="
					+ this.regPlugin.getBrokerPublishingInboundURI() + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] register FREE failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doInstallPublishingPlugin</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 */
	public void doInstallPublishingPlugin() {
		try {
			this.pubPlugin = new PublishingPlugin();
			this.pubPlugin.setPluginURI(PUB_PLUGIN_URI + "-" + officeId.value());
			this.pubPlugin.setReceptionPortURI(this.receivingPlugin.getReceptionPortURI());
			this.pubPlugin.setRegistrationPlugin(this.regPlugin);
			this.pubPlugin.setAbnormalTerminationNotificationInboundPortURI(this.notificationInboundPort.getPortURI());
			this.installPlugin(this.pubPlugin);
			this.traceMessage("[" + officeId + "] PublishingPlugin installed (channel=" + alertChannel + ")\n");
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] install PublishingPlugin failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doPublishAlert</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param type	the type used by this operation.
	 * @param level	the level used by this operation.
	 * @param durationMinutes	the duration minutes used by this operation.
	 */
	public void doPublishAlert(MeteoAlertI.AlertType type, MeteoAlertI.Level level, long durationMinutes) {
		try {
			MessageI msg = makeAlertMessage(type, level, durationMinutes);
			this.traceMessage("[" + officeId + "] publish alert on " + alertChannel
					+ " region=" + region + " level=" + level + " type=" + type
					+ " durationMin=" + durationMinutes + "\n");
			this.pubPlugin.publish(this.alertChannel, msg);
		} catch (UnknownChannelException e) {
			this.traceMessage("[" + officeId + "] publish refused (UnknownChannel): " + alertChannel + "\n");
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] publish failed: " + e + "\n");
		}
	}

	/**
	 * Execute the <code>doPublishAlertBurst</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param types	the types used by this operation.
	 * @param levels	the levels used by this operation.
	 * @param durationMinutes	the duration minutes used by this operation.
	 */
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

	/**
	 * Execute the <code>doAsyncPublishAlertAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param type	the type used by this operation.
	 * @param level	the level used by this operation.
	 * @param durationMinutes	the duration minutes used by this operation.
	 */
	public void doAsyncPublishAlertAndNotify(MeteoAlertI.AlertType type, MeteoAlertI.Level level, long durationMinutes) {
		try {
			MessageI msg = makeAlertMessage(type, level, durationMinutes);
			this.traceMessage("[" + officeId + "] async publish+notify alert on " + alertChannel + " level=" + level + "\n");
			this.pubPlugin.asyncPublishAndNotify(this.alertChannel, msg);
		} catch (Exception e) {
			this.traceMessage("[" + officeId + "] async alert publish call failed locally: " + e + "\n");
		}
	}

	/**
	 * Implementation of the inherited <code>notifyAbnormalTermination</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param offeredInterface	the offered interface used by this operation.
	 * @param inboundPortURI	the inbound port uri used by this operation.
	 * @param serviceName	the service name used by this operation.
	 * @param actualParameters	the actual parameters used by this operation.
	 * @param t	the t used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void notifyAbnormalTermination(
			Class<? extends OfferedCI> offeredInterface,
			String inboundPortURI,
			String serviceName,
			Serializable[] actualParameters,
			Throwable t) throws Exception {
		this.traceMessage("[" + officeId + "] abnormal termination notified by " + serviceName + ": " + t + "\n");
	}

	/**
	 * Implementation of the inherited <code>finalise</code> operation.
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
	public synchronized void finalise() throws Exception {
		super.finalise();
	}

	/**
	 * Implementation of the inherited <code>shutdown</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @throws ComponentShutdownException	if the operation cannot be completed.
	 */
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

	/**
	 * Execute the <code>asyncReceiveFromBroker</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 */
	public void asyncReceiveFromBroker(String channel, MessageI message) {
		this.traceMessage("[ASYNC-IN] owner=" + this.getClass().getSimpleName()
				+ " channel=" + channel + " one message\n");
		if (this.receivingPlugin == null) {
			this.traceMessage("[ASYNC-IN] receivingPlugin == null, message dropped on channel " + channel + "\n");
			return;
		}
		this.receivingPlugin.receive(channel, message);
	}

	/**
	 * Execute the <code>asyncReceiveFromBroker</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 */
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
