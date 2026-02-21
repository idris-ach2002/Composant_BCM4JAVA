package fr.sorbonne_u.cps.pubsub.system.broker;

import java.rmi.RemoteException;

import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;

public class PrivilegedConnector extends PublishingConnector implements PrivilegedClientCI {

    @Override
    public boolean channelExists(String channel)
            throws RemoteException {

        return ((PrivilegedClientCI) this.offering)
                .channelExists(channel);
    }

    @Override
    public boolean channelQuotaReached(String receptionPortURI)
            throws RemoteException, UnknownIdentifierException {

        return ((PrivilegedClientCI) this.offering)
                .channelQuotaReached(receptionPortURI);
    }

    @Override
    public void createChannel(String receptionPortURI,
            String channel)
            throws RemoteException,
            UnknownIdentifierException,
            AlreadyExistingChannelException,
            ChannelQuotaExceededException {

        ((PrivilegedClientCI) this.offering)
                .createChannel(receptionPortURI, channel);
    }

    @Override
    public void destroyChannel(String receptionPortURI,
            String channel)
            throws RemoteException,
            UnknownIdentifierException,
            UnknownChannelException {

        ((PrivilegedClientCI) this.offering)
                .destroyChannel(receptionPortURI, channel);
    }

    @Override
    public void destroyChannelNow(String receptionPortURI,
            String channel)
            throws RemoteException,
            UnknownIdentifierException,
            UnknownChannelException {

        ((PrivilegedClientCI) this.offering)
                .destroyChannelNow(receptionPortURI, channel);
    }
}
