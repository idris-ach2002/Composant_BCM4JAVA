package fr.sorbonne_u.cps.pubsub.plugins;

import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnauthorisedClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.plugins.interfaces.PrivilegedClientI;
import fr.sorbonne_u.cps.pubsub.system.ports.PrivilegedClientOutboundPort;

public class PrivilegedPlugin extends AbstractPlugin implements PrivilegedClientI {

    private static final long serialVersionUID = 1L;

    protected PrivilegedClientOutboundPort adminOut;
    protected String adminOutURI;

    // configuration
    protected String brokerAdminInboundURI;
    protected String receptionPortURI;
    protected transient RegistrationCI registration;

    protected volatile boolean connected;

    // local ownership
    protected final Set<String> createdChannels = new HashSet<>();
    protected final Map<String, Set<String>> authorisedUsers = new HashMap<>();

    // ------------------------------------------------------------
    // Configuration helpers
    // ------------------------------------------------------------

    public void setBrokerAdminInboundURI(String uri) {
        this.brokerAdminInboundURI = uri;
    }

    public void setReceptionPortURI(String uri) {
        this.receptionPortURI = uri;
    }

    public void setRegistrationServicesReference(RegistrationCI reg) {
        this.registration = reg;
    }

    // ------------------------------------------------------------
    // Lifecycle
    // ------------------------------------------------------------

    @Override
    public void installOn(ComponentI owner) throws Exception {
        super.installOn(owner);
        this.addRequiredInterface(PrivilegedClientCI.class);

        this.adminOutURI = AbstractPort.generatePortURI();
        this.adminOut = new PrivilegedClientOutboundPort(this.adminOutURI, owner);
        this.adminOut.publishPort();
    }

    @Override
    public void initialise() throws Exception {
        if (this.brokerAdminInboundURI == null || this.brokerAdminInboundURI.isEmpty()) {
            throw new IllegalStateException("brokerAdminInboundURI not set");
        }

        this.getOwner().doPortConnection(
                this.adminOut.getPortURI(),
                this.brokerAdminInboundURI,
                fr.sorbonne_u.cps.pubsub.system.broker.PrivilegedConnector.class.getCanonicalName()
        );

        this.connected = true;
        super.initialise();
    }

    @Override
    public void finalise() throws Exception {
        try {
            if (this.connected) {
                this.getOwner().doPortDisconnection(this.adminOut.getPortURI());
            }
        } catch (Exception ignore) {}
        super.finalise();
    }

    @Override
    public void uninstall() throws Exception {
        try {
            this.adminOut.unpublishPort();
            this.adminOut.destroyPort();
        } finally {
            this.removeRequiredInterface(PrivilegedClientCI.class);
        }
        super.uninstall();
    }

    // ------------------------------------------------------------
    // Internal helpers
    // ------------------------------------------------------------

    protected void ensureRegistered() throws UnknownClientException {
        if (this.registration == null)
            throw new UnknownClientException("RegistrationCI not set");

        try {
            if (!this.registration.registered(this.receptionPortURI))
                throw new UnknownClientException(this.receptionPortURI);
        } catch (UnknownClientException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    protected void ensureChannelExists(String channel)
            throws UnknownChannelException {
        try {
            if (!this.registration.channelExists(channel))
                throw new UnknownChannelException(channel);
        } catch (UnknownChannelException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    protected void ensureOwner(String channel)
            throws UnauthorisedClientException {
        if (!this.createdChannels.contains(channel))
            throw new UnauthorisedClientException(channel);
    }

    // ------------------------------------------------------------
    // PrivilegedClientI
    // ------------------------------------------------------------

    @Override
    public boolean hasCreatedChannel(String channel)
            throws UnknownClientException, UnknownChannelException {

        ensureRegistered();
        ensureChannelExists(channel);
        return this.createdChannels.contains(channel);
    }

    @Override
    public boolean channelQuotaReached() throws UnknownClientException {
        ensureRegistered();
        try {
            return this.adminOut.channelQuotaReached(this.receptionPortURI);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void createChannel(String channel, String authorisedUsersStr)
            throws UnknownClientException,
                   AlreadyExistingChannelException,
                   ChannelQuotaExceededException {

        ensureRegistered();

        try {
            this.adminOut.createChannel(this.receptionPortURI, channel);
            this.createdChannels.add(channel);

            if (authorisedUsersStr != null && !authorisedUsersStr.isEmpty()) {
                Set<String> users =
                        new HashSet<>(Arrays.asList(authorisedUsersStr.split(",")));
                this.authorisedUsers.put(channel, users);
            }

        } catch (AlreadyExistingChannelException |
                 ChannelQuotaExceededException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public boolean isAuthorisedUser(String channel, String uri)
            throws UnknownClientException, UnknownChannelException {

        ensureRegistered();
        ensureChannelExists(channel);

        Set<String> users = this.authorisedUsers.get(channel);
        return users != null && users.contains(uri);
    }

    @Override
    public void modifyAuthorisedUser(String channel, String authorisedUsersStr)
            throws UnknownClientException,
                   UnknownChannelException,
                   UnauthorisedClientException {

        ensureRegistered();
        ensureChannelExists(channel);
        ensureOwner(channel);

        Set<String> users =
                new HashSet<>(Arrays.asList(authorisedUsersStr.split(",")));
        this.authorisedUsers.put(channel, users);
    }

    @Override
    public void destroyChannel(String channel)
            throws UnknownClientException,
                   UnknownChannelException,
                   UnauthorisedClientException {

        ensureRegistered();
        ensureChannelExists(channel);
        ensureOwner(channel);

        try {
            this.adminOut.destroyChannel(this.receptionPortURI, channel);
            this.createdChannels.remove(channel);
            this.authorisedUsers.remove(channel);
        } catch (UnknownChannelException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public void destroyChannelNow(String channel)
            throws UnknownClientException,
                   UnknownChannelException,
                   UnauthorisedClientException {

        ensureRegistered();
        ensureChannelExists(channel);
        ensureOwner(channel);

        try {
            this.adminOut.destroyChannelNow(this.receptionPortURI, channel);
            this.createdChannels.remove(channel);
            this.authorisedUsers.remove(channel);
        } catch (UnknownChannelException e) {
            throw e;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}