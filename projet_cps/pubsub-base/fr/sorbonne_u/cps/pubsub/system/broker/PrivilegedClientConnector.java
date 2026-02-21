package fr.sorbonne_u.cps.pubsub.system.broker;

import java.rmi.RemoteException;
import java.util.ArrayList;

import fr.sorbonne_u.components.connectors.AbstractConnector;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;

/** Connector implementing {@link PrivilegedClientCI}. */
public class PrivilegedClientConnector extends AbstractConnector implements PrivilegedClientCI {
	@Override
	public boolean channelExists(String channel) {
		try {
			return ((PrivilegedClientCI) this.offering).channelExists(channel);
		} catch (RemoteException e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public boolean channelQuotaReached(String receptionPortURI) throws UnknownIdentifierException {
		try {
			return ((PrivilegedClientCI) this.offering).channelQuotaReached(receptionPortURI);
		} catch (UnknownIdentifierException e) {
			throw new RuntimeException(e);
		} catch (RemoteException e) {
			throw new RuntimeException(e);

		}
	}

	@Override
	public void createChannel(String receptionPortURI, String channel)
			throws UnknownIdentifierException, AlreadyExistingChannelException, ChannelQuotaExceededException {
		try {
			((PrivilegedClientCI) this.offering).createChannel(receptionPortURI, channel);
		} catch (UnknownIdentifierException e) {
			throw e;
		} catch (ChannelQuotaExceededException e) {
			throw e;
		} catch (AlreadyExistingChannelException e) {
			throw e;
		} catch (RemoteException e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void destroyChannel(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException {
		try {
			((PrivilegedClientCI) this.offering).destroyChannel(receptionPortURI, channel);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (UnknownIdentifierException e) {
			throw e;
		} catch (RemoteException e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void destroyChannelNow(String receptionPortURI, String channel)
			throws UnknownIdentifierException, UnknownChannelException {
		try {
			((PrivilegedClientCI) this.offering).destroyChannelNow(receptionPortURI, channel);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (UnknownIdentifierException e) {
			throw e;
		} catch (RemoteException e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void publish(String receptionPortURI, String channel, MessageI message) throws UnknownChannelException {
		try {
			((PrivilegedClientCI) this.offering).publish(receptionPortURI, channel, message);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (RemoteException e) {
			throw new RuntimeException(e);
		}
	}

	@Override
	public void publish(String receptionPortURI, String channel, ArrayList<MessageI> messages)
			throws UnknownChannelException {
		try {
			((PrivilegedClientCI) this.offering).publish(receptionPortURI, channel, messages);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (RemoteException e) {
			throw new RuntimeException(e);
		}
	}
}
