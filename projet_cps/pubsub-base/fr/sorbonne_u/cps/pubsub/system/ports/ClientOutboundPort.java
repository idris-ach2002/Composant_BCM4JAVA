package fr.sorbonne_u.cps.pubsub.system.ports;

import java.util.ArrayList;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractOutboundPort;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;

/**
 * The class <code>ClientOutboundPort</code> implements one component of the CPS publish/subscribe application.
 *
 * <p><strong>Description</strong></p>
 *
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
public class ClientOutboundPort extends AbstractOutboundPort implements PublishingCI {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Create an instance of <code>ClientOutboundPort</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * pre	{@code owner != null}
	 * post	{@code getClass() == ClientOutboundPort.class}
	 * </pre>
	 *
	 * @param uri	the uri used by this operation.
	 * @param owner	the owner used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	public ClientOutboundPort(String uri, ComponentI owner) throws Exception {
		super(uri, PublishingCI.class, owner);
	}

	/**
	 * Implementation of the inherited <code>publish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code message != null}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void publish(String receptionPortURI, String channel, MessageI message) throws Exception {
		((PublishingCI) this.getConnector()).publish(receptionPortURI, channel, message);
	}

	/**
	 * Implementation of the inherited <code>publish</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code messages != null}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void publish(String receptionPortURI, String channel, ArrayList<MessageI> messages) throws Exception {
		((PublishingCI) this.getConnector()).publish(receptionPortURI, channel, messages);
	}

	/**
	 * Implementation of the inherited <code>asyncPublishAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code message != null}
	 * pre	{@code notificationInbounhdPortURI != null && !notificationInbounhdPortURI.isEmpty()}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param message	the message used by this operation.
	 * @param notificationInbounhdPortURI	the notification inbounhd port uri used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void asyncPublishAndNotify(
			String receptionPortURI,
			String channel,
			MessageI message,
			String notificationInbounhdPortURI) throws Exception {
		((PublishingCI) this.getConnector()).asyncPublishAndNotify(
				receptionPortURI,
				channel,
				message,
				notificationInbounhdPortURI);
	}

	/**
	 * Implementation of the inherited <code>asyncPublishAndNotify</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code messages != null}
	 * pre	{@code notificationInbounhdPortURI != null && !notificationInbounhdPortURI.isEmpty()}
	 * post	{@code channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param messages	the messages used by this operation.
	 * @param notificationInbounhdPortURI	the notification inbounhd port uri used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void asyncPublishAndNotify(
			String receptionPortURI,
			String channel,
			ArrayList<MessageI> messages,
			String notificationInbounhdPortURI) throws Exception {
		((PublishingCI) this.getConnector()).asyncPublishAndNotify(
				receptionPortURI,
				channel,
				messages,
				notificationInbounhdPortURI);
	}
}
