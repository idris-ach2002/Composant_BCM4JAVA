package fr.sorbonne_u.cps.pubsub.system.broker;

import java.rmi.RemoteException;
import java.util.ArrayList;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;

public class BrokerPrivilegedClientInboundPort
        extends AbstractInboundPort
        implements PrivilegedClientCI {

    private static final long serialVersionUID = 1L;

    public BrokerPrivilegedClientInboundPort(String uri, ComponentI owner)
            throws Exception {
        super(uri, PrivilegedClientCI.class, owner);
        assert owner instanceof Broker;
    }

    // ------------------------------------------------------------
    // Publishing
    // ------------------------------------------------------------

    @Override
    public void publish(String receptionPortURI,
                        String channel,
                        MessageI message)
            throws RemoteException, UnknownChannelException {

        try {
            this.getOwner().handleRequest(o -> {
                ((Broker) o).publish(receptionPortURI, channel, message);
                return null;
            });
        } catch (UnknownChannelException e) {
            throw e;
        } catch (Exception e) {
            throw new RemoteException(e.getMessage(), e);
        }
    }

    @Override
    public void publish(String receptionPortURI,
                        String channel,
                        ArrayList<MessageI> messages)
            throws RemoteException, UnknownChannelException {

        try {
            this.getOwner().handleRequest(o -> {
                ((Broker) o).publish(receptionPortURI, channel, messages);
                return null;
            });
        } catch (UnknownChannelException e) {
            throw e;
        } catch (Exception e) {
            throw new RemoteException(e.getMessage(), e);
        }
    }

    // ------------------------------------------------------------
    // Administration
    // ------------------------------------------------------------

    @Override
    public boolean channelExists(String channel)
            throws RemoteException {

        try {
            return this.getOwner().handleRequest(
                o -> ((Broker) o).channelExists(channel)
            );
        } catch (Exception e) {
            throw new RemoteException(e.getMessage(), e);
        }
    }

    @Override
    public boolean channelQuotaReached(String receptionPortURI)
            throws RemoteException, UnknownIdentifierException {

        try {
            return this.getOwner().handleRequest(
                o -> ((Broker) o).channelQuotaReached(receptionPortURI)
            );
        } catch (UnknownIdentifierException e) {
            throw e;
        } catch (Exception e) {
            throw new RemoteException(e.getMessage(), e);
        }
    }

    @Override
    public void createChannel(String receptionPortURI, String channel)
            throws RemoteException,
                   UnknownIdentifierException,
                   AlreadyExistingChannelException,
                   ChannelQuotaExceededException {

        try {
            this.getOwner().handleRequest(o -> {
                ((Broker) o).createChannel(receptionPortURI, channel);
                return null;
            });
        } catch (UnknownIdentifierException |
                 AlreadyExistingChannelException |
                 ChannelQuotaExceededException e) {
            throw e;
        } catch (Exception e) {
            throw new RemoteException(e.getMessage(), e);
        }
    }

    @Override
    public void destroyChannel(String receptionPortURI, String channel)
            throws RemoteException,
                   UnknownIdentifierException,
                   UnknownChannelException {

        try {
            this.getOwner().handleRequest(o -> {
                ((Broker) o).destroyChannel(receptionPortURI, channel);
                return null;
            });
        } catch (UnknownIdentifierException |
                 UnknownChannelException e) {
            throw e;
        } catch (Exception e) {
            throw new RemoteException(e.getMessage(), e);
        }
    }

    @Override
    public void destroyChannelNow(String receptionPortURI, String channel)
            throws RemoteException,
                   UnknownIdentifierException,
                   UnknownChannelException {

        try {
            this.getOwner().handleRequest(o -> {
                ((Broker) o).destroyChannelNow(receptionPortURI, channel);
                return null;
            });
        } catch (UnknownIdentifierException |
                 UnknownChannelException e) {
            throw e;
        } catch (Exception e) {
            throw new RemoteException(e.getMessage(), e);
        }
    }
}
