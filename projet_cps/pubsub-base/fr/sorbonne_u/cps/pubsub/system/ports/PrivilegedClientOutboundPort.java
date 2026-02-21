package fr.sorbonne_u.cps.pubsub.system.ports;

import java.rmi.RemoteException;
import java.util.ArrayList;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractOutboundPort;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;

/** Outbound port for {@link PrivilegedClientCI}. */
public class PrivilegedClientOutboundPort extends AbstractOutboundPort
implements PrivilegedClientCI
{
	private static final long serialVersionUID = 1L;

	public PrivilegedClientOutboundPort(String uri, ComponentI owner) throws Exception {
		super(uri, PrivilegedClientCI.class, owner);
	}

	@Override
	public boolean channelExists(String channel) throws RemoteException {
		try {
			return ((PrivilegedClientCI) this.getConnector()).channelExists(channel);
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public boolean channelQuotaReached(String receptionPortURI)
	throws RemoteException, UnknownIdentifierException
	{
		try {
			return ((PrivilegedClientCI) this.getConnector()).channelQuotaReached(receptionPortURI);
		} catch (UnknownIdentifierException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void createChannel(String receptionPortURI, String channel)
	throws RemoteException, UnknownIdentifierException,
			AlreadyExistingChannelException, ChannelQuotaExceededException
	{
		try {
			((PrivilegedClientCI) this.getConnector()).createChannel(receptionPortURI, channel);
		} catch (UnknownIdentifierException | AlreadyExistingChannelException | ChannelQuotaExceededException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void destroyChannel(String receptionPortURI, String channel)
	throws RemoteException, UnknownIdentifierException, UnknownChannelException
	{
		try {
			((PrivilegedClientCI) this.getConnector()).destroyChannel(receptionPortURI, channel);
		} catch (UnknownIdentifierException | UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void destroyChannelNow(String receptionPortURI, String channel)
	throws RemoteException, UnknownIdentifierException, UnknownChannelException
	{
		try {
			((PrivilegedClientCI) this.getConnector()).destroyChannelNow(receptionPortURI, channel);
		} catch (UnknownIdentifierException | UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	// -------------------------------------------------------------------------
	// PublishingCI part
	// -------------------------------------------------------------------------

	@Override
	public void publish(String receptionPortURI, String channel, MessageI message)
	throws RemoteException, UnknownChannelException
	{
		try {
			((PrivilegedClientCI) this.getConnector()).publish(receptionPortURI, channel, message);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}

	@Override
	public void publish(String receptionPortURI, String channel, ArrayList<MessageI> messages)
	throws RemoteException, UnknownChannelException
	{
		try {
			((PrivilegedClientCI) this.getConnector()).publish(receptionPortURI, channel, messages);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			throw new RemoteException(e.getMessage(), e);
		}
	}
}
