package fr.sorbonne_u.cps.pubsub.system.broker;

import java.util.ArrayList;

import fr.sorbonne_u.components.connectors.AbstractConnector;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;

/**
 * The class <code>PrivilegedClientConnector</code> implements one component of the CPS publish/subscribe application.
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
public class PrivilegedClientConnector extends AbstractConnector implements PrivilegedClientCI {
	/**
	 * Implementation of the inherited <code>hasCreatedChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * post	{@code return == (((PrivilegedClientCI) this.offering).hasCreatedChannel(receptionPortURI, channel))}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public boolean hasCreatedChannel(String receptionPortURI, String channel) throws Exception {
		return ((PrivilegedClientCI) this.offering).hasCreatedChannel(receptionPortURI, channel);
	}

	/**
	 * Implementation of the inherited <code>channelQuotaReached</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * post	{@code return == (((PrivilegedClientCI) this.offering).channelQuotaReached(receptionPortURI))}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public boolean channelQuotaReached(String receptionPortURI) throws Exception {
		return ((PrivilegedClientCI) this.offering).channelQuotaReached(receptionPortURI);
	}

	/**
	 * Implementation of the inherited <code>createChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code autorisedUsers != null}
	 * post	{@code channelExist(channel)}
	 * post	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param autorisedUsers	the autorised users used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void createChannel(String receptionPortURI, String channel, String autorisedUsers) throws Exception {
		((PrivilegedClientCI) this.offering).createChannel(receptionPortURI, channel, autorisedUsers);
	}


	/**
	 * Implementation of the inherited <code>modifyAuthorisedUsers</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code autorisedUsers != null}
	 * pre	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * post	the channel authorisation expression is updated.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param autorisedUsers	the autorised users used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void modifyAuthorisedUsers(String receptionPortURI, String channel, String autorisedUsers)
	throws Exception {
		((PrivilegedClientCI) this.offering).modifyAuthorisedUsers(receptionPortURI, channel, autorisedUsers);
	}



	/**
	 * Implementation of the inherited <code>destroyChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * post	{@code !isAcceptingPublications(channel) || !channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void destroyChannel(String receptionPortURI, String channel) throws Exception {
		((PrivilegedClientCI) this.offering).destroyChannel(receptionPortURI, channel);
	}

	/**
	 * Implementation of the inherited <code>destroyChannelNow</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code receptionPortURI != null && !receptionPortURI.isEmpty()}
	 * pre	{@code channel != null && !channel.isEmpty()}
	 * pre	{@code hasCreatedChannel(receptionPortURI, channel)}
	 * post	{@code !channelExist(channel)}
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void destroyChannelNow(String receptionPortURI, String channel) throws Exception {
		((PrivilegedClientCI) this.offering).destroyChannelNow(receptionPortURI, channel);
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
		((PrivilegedClientCI) this.offering).publish(receptionPortURI, channel, message);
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
		((PrivilegedClientCI) this.offering).publish(receptionPortURI, channel, messages);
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
		((PrivilegedClientCI) this.offering).asyncPublishAndNotify(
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
		((PrivilegedClientCI) this.offering).asyncPublishAndNotify(
				receptionPortURI,
				channel,
				messages,
				notificationInbounhdPortURI);
	}
}
