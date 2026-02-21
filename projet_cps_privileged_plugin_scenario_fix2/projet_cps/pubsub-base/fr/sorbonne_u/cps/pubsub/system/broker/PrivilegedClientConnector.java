package fr.sorbonne_u.cps.pubsub.system.broker;

import java.util.ArrayList;

import fr.sorbonne_u.components.connectors.AbstractConnector;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;

/** Connector implementing {@link PrivilegedClientCI}. */
public class PrivilegedClientConnector extends AbstractConnector
implements PrivilegedClientCI
{
	@Override
	public boolean channelExists(String channel) throws Exception {
		return ((PrivilegedClientCI) this.offering).channelExists(channel);
	}

	@Override
	public boolean channelQuotaReached(String receptionPortURI)
	throws Exception, UnknownIdentifierException
	{
		return ((PrivilegedClientCI) this.offering).channelQuotaReached(receptionPortURI);
	}

	@Override
	public void createChannel(String receptionPortURI, String channel)
	throws Exception, UnknownIdentifierException,
			AlreadyExistingChannelException, ChannelQuotaExceededException
	{
		((PrivilegedClientCI) this.offering).createChannel(receptionPortURI, channel);
	}

	@Override
	public void destroyChannel(String receptionPortURI, String channel)
	throws Exception, UnknownIdentifierException, UnknownChannelException
	{
		((PrivilegedClientCI) this.offering).destroyChannel(receptionPortURI, channel);
	}

	@Override
	public void destroyChannelNow(String receptionPortURI, String channel)
	throws Exception, UnknownIdentifierException, UnknownChannelException
	{
		((PrivilegedClientCI) this.offering).destroyChannelNow(receptionPortURI, channel);
	}

	@Override
	public void publish(String receptionPortURI, String channel, MessageI message)
	throws Exception, UnknownChannelException
	{
		((PrivilegedClientCI) this.offering).publish(receptionPortURI, channel, message);
	}

	@Override
	public void publish(String receptionPortURI, String channel, ArrayList<MessageI> messages)
	throws Exception, UnknownChannelException
	{
		((PrivilegedClientCI) this.offering).publish(receptionPortURI, channel, messages);
	}
}
