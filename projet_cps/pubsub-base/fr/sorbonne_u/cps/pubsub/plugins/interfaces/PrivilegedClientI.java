package fr.sorbonne_u.cps.pubsub.plugins.interfaces;

import fr.sorbonne_u.components.PluginI;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;

// -----------------------------------------------------------------------------
/**
 * The interface <code>PrivilegedClientI</code> declares the signatures of
 * methods that a privileged client plug-in must implement.
 *
 * <p>
 * This interface mirrors the component interface {@code PrivilegedClientCI}
 * while hiding from the owner component the {@code receptionPortURI} parameter
 * (the URI of the inbound port offering {@code ReceivingCI}) that identifies
 * the client on the publication/subscription system.
 * </p>
 */
public interface PrivilegedClientI extends PluginI
{
	/** Return true if {@code channel} exists, otherwise false. */
	public boolean channelExist(String channel);

	/** Return true if the channel quota for the client has been reached. */
	public boolean channelQuotaReached() throws UnknownClientException;

	/** Create a channel. */
	public void createChannel(String channel)
	throws UnknownClientException,
		   AlreadyExistingChannelException,
		   ChannelQuotaExceededException;

	/** Destroy a channel once it has no more pending messages. */
	public void destroyChannel(String channel)
	throws UnknownClientException,
		   UnknownChannelException;

	/** Destroy a channel immediately. */
	public void destroyChannelNow(String channel)
	throws UnknownClientException,
		   UnknownChannelException;
}

