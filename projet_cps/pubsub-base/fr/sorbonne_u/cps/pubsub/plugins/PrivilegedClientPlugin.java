package fr.sorbonne_u.cps.pubsub.plugins;

import java.util.ArrayList;

import fr.sorbonne_u.components.AbstractPlugin;
import fr.sorbonne_u.components.AbstractPort;
import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnauthorisedClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;
import fr.sorbonne_u.cps.pubsub.plugins.interfaces.PrivilegedClientI;
import fr.sorbonne_u.cps.pubsub.system.broker.PrivilegedClientConnector;
import fr.sorbonne_u.cps.pubsub.system.ports.PrivilegedClientOutboundPort;

/**
 * The class <code>PrivilegedClientPlugin</code> documents the role played by this type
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
public class PrivilegedClientPlugin extends AbstractPlugin implements PrivilegedClientI {
	/**
	 * Attribute storing the serial version uid associated with this instance.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * Attribute storing the priv out associated with this instance.
	 */
	protected PrivilegedClientOutboundPort privOut;
	/**
	 * Attribute storing the priv out uri associated with this instance.
	 */
	protected String privOutURI;
	/**
	 * Attribute storing the broker privileged inbound uri associated with this instance.
	 */
	protected String brokerPrivilegedInboundURI;
	/**
	 * Attribute storing the reception port uri associated with this instance.
	 */
	protected String receptionPortURI;
	/**
	 * Attribute storing the registration plugin associated with this instance.
	 */
	protected RegistrationPlugin registrationPlugin;

	/**
	 * Return the peel value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param t	the t used by this operation.
	 * @return	the result produced by this operation.
	 */
	protected static Throwable peel(Throwable t) {
		Throwable cur = t;
		while (cur != null) {
			if (cur instanceof java.util.concurrent.ExecutionException
					|| cur instanceof java.rmi.RemoteException
					|| cur instanceof RuntimeException) {
				Throwable next = cur.getCause();
				if (next != null && next != cur) {
					cur = next;
					continue;
				}
			}
			break;
		}
		return cur == null ? t : cur;
	}

	/**
	 * Return the find cause value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param t	the t used by this operation.
	 * @param clazz	the clazz used by this operation.
	 * @return	the result produced by this operation.
	 */
	protected static <T extends Throwable> T findCause(Throwable t, Class<T> clazz) {
		Throwable cur = t;
		while (cur != null) {
			if (clazz.isInstance(cur)) {
				return clazz.cast(cur);
			}
			cur = cur.getCause();
		}
		return null;
	}

	/**
	 * Execute the <code>setBrokerPrivilegedInboundURI</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param uri	the uri used by this operation.
	 */
	public void setBrokerPrivilegedInboundURI(String uri) {
		this.brokerPrivilegedInboundURI = uri;
	}

	/**
	 * Execute the <code>setReceptionPortURI</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param uri	the uri used by this operation.
	 */
	public void setReceptionPortURI(String uri) {
		this.receptionPortURI = uri;
	}

	/**
	 * Execute the <code>setRegistrationPlugin</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param registrationPlugin	the registration plugin used by this operation.
	 */
	public void setRegistrationPlugin(RegistrationPlugin registrationPlugin) {
		this.registrationPlugin = registrationPlugin;
	}

	/**
	 * Return the get privileged client services reference value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public PrivilegedClientCI getPrivilegedClientServicesReference() {
		return this.privOut;
	}

	/**
	 * Implementation of the inherited <code>installOn</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param owner	the owner used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void installOn(ComponentI owner) throws Exception {
		super.installOn(owner);
		this.addRequiredInterface(PrivilegedClientCI.class);
		this.privOutURI = AbstractPort.generatePortURI();
		this.privOut = new PrivilegedClientOutboundPort(this.privOutURI, owner);
		this.privOut.publishPort();
	}

	/**
	 * Implementation of the inherited <code>initialise</code> operation.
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
	public void initialise() throws Exception {
		super.initialise();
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
	public void finalise() throws Exception {
		try {
			if (this.privOut != null && this.privOut.connected()) {
				this.getOwner().doPortDisconnection(this.privOut.getPortURI());
			}
		} catch (Exception ignore) {
		}
		super.finalise();
	}

	/**
	 * Implementation of the inherited <code>uninstall</code> operation.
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
	public void uninstall() throws Exception {
		try {
			if (this.privOut != null && this.privOut.connected()) {
				this.getOwner().doPortDisconnection(this.privOut.getPortURI());
			}
			if (this.privOut != null) {
				this.privOut.unpublishPort();
				this.privOut.destroyPort();
			}
		} finally {
			this.removeRequiredInterface(PrivilegedClientCI.class);
		}
		super.uninstall();
	}

	/**
	 * Execute the <code>ensureRegistrationPlugin</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	protected void ensureRegistrationPlugin() throws UnknownClientException {
		if (this.registrationPlugin == null) {
			throw new UnknownClientException("registration plugin not set in PrivilegedClientPlugin");
		}
	}

	/**
	 * Execute the <code>ensureRegistered</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	protected void ensureRegistered() throws UnknownClientException {
		this.ensureRegistrationPlugin();
		if (!this.registrationPlugin.registered()) {
			throw new UnknownClientException("client not registered: " + this.receptionPortURI);
		}
	}

	/**
	 * Return the resolve privileged inbound uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	protected String resolvePrivilegedInboundURI() throws UnknownClientException {
		if (this.brokerPrivilegedInboundURI != null && !this.brokerPrivilegedInboundURI.isEmpty()) {
			return this.brokerPrivilegedInboundURI;
		}
		this.ensureRegistrationPlugin();
		String uri = this.registrationPlugin.getBrokerPrivilegedInboundURI();
		if (uri == null || uri.isEmpty()) {
			throw new UnknownClientException("no broker privileged URI available; register first");
		}
		return uri;
	}

	/**
	 * Execute the <code>ensureConnected</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	protected void ensureConnected() throws UnknownClientException {
		String targetURI = this.resolvePrivilegedInboundURI();
		try {
			if (this.privOut.connected()) {
				String currentTarget = this.privOut.getServerPortURI();
				if (targetURI.equals(currentTarget)) {
					return;
				}
				this.getOwner().doPortDisconnection(this.privOut.getPortURI());
			}
			this.getOwner().doPortConnection(
					this.privOut.getPortURI(),
					targetURI,
					PrivilegedClientConnector.class.getCanonicalName());
			this.brokerPrivilegedInboundURI = targetURI;
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
	}

	/**
	 * Implementation of the inherited <code>channelExist</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public boolean channelExist(String channel) {
		try {
			return this.registrationPlugin != null && this.registrationPlugin.channelExist(channel);
		} catch (Exception e) {
			return false;
		}
	}

	/**
	 * Implementation of the inherited <code>channelQuotaReached</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 */
	@Override
	public boolean channelQuotaReached() throws UnknownClientException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			return this.privOut.channelQuotaReached(this.receptionPortURI);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null) throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	/**
	 * Return the has created channel value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	public boolean hasCreatedChannel(String channel) throws UnknownClientException, UnknownChannelException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			return this.privOut.hasCreatedChannel(this.receptionPortURI, channel);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null) throw uce;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null) throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	/**
	 * Implementation of the inherited <code>createChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws AlreadyExistingChannelException	if the operation cannot be completed.
	 * @throws ChannelQuotaExceededException	if the operation cannot be completed.
	 */
	@Override
	public void createChannel(String channel)
	throws UnknownClientException, AlreadyExistingChannelException, ChannelQuotaExceededException {
		this.createChannel(channel, ".*");
	}

	/**
	 * Execute the <code>createChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param authorisedUsers	the authorised users used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws AlreadyExistingChannelException	if the operation cannot be completed.
	 * @throws ChannelQuotaExceededException	if the operation cannot be completed.
	 */
	public void createChannel(String channel, String authorisedUsers)
	throws UnknownClientException, AlreadyExistingChannelException, ChannelQuotaExceededException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			this.privOut.createChannel(this.receptionPortURI, channel, authorisedUsers);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (AlreadyExistingChannelException | ChannelQuotaExceededException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			AlreadyExistingChannelException aec = findCause(root, AlreadyExistingChannelException.class);
			if (aec != null) throw aec;
			ChannelQuotaExceededException cqe = findCause(root, ChannelQuotaExceededException.class);
			if (cqe != null) throw cqe;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null) throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	/**
	 * Execute the <code>modifyAuthorisedUsers</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @param authorisedUsers	the authorised users used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	public void modifyAuthorisedUsers(String channel, String authorisedUsers)
	throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			this.privOut.modifyAuthorisedUsers(this.receptionPortURI, channel, authorisedUsers);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null) throw uce;
			UnauthorisedClientException uae = findCause(root, UnauthorisedClientException.class);
			if (uae != null) throw uae;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null) throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	/**
	 * Implementation of the inherited <code>destroyChannel</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	@Override
	public void destroyChannel(String channel) throws UnknownClientException, UnknownChannelException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			this.privOut.destroyChannel(this.receptionPortURI, channel);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null) throw uce;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null) throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	/**
	 * Implementation of the inherited <code>destroyChannelNow</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 */
	@Override
	public void destroyChannelNow(String channel) throws UnknownClientException, UnknownChannelException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			this.privOut.destroyChannelNow(this.receptionPortURI, channel);
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null) throw uce;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null) throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	/**
	 * Execute the <code>publish</code> operation.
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
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	public void publish(String channel, MessageI message)
	throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			if (!this.registrationPlugin.channelAuthorised(channel)) {
				throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
			}
			this.privOut.publish(this.receptionPortURI, channel, message);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null) throw uce;
			UnauthorisedClientException uae = findCause(root, UnauthorisedClientException.class);
			if (uae != null) throw uae;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null) throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}

	/**
	 * Execute the <code>publish</code> operation.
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
	 * @throws UnknownClientException	if the operation cannot be completed.
	 * @throws UnknownChannelException	if the operation cannot be completed.
	 * @throws UnauthorisedClientException	if the operation cannot be completed.
	 */
	public void publish(String channel, ArrayList<MessageI> messages)
	throws UnknownClientException, UnknownChannelException, UnauthorisedClientException {
		this.ensureRegistered();
		this.ensureConnected();
		try {
			if (!this.registrationPlugin.channelAuthorised(channel)) {
				throw new UnauthorisedClientException(this.receptionPortURI + " not authorised on " + channel);
			}
			this.privOut.publish(this.receptionPortURI, channel, messages);
		} catch (UnknownChannelException e) {
			throw e;
		} catch (UnknownIdentifierException e) {
			throw new UnknownClientException(e);
		} catch (UnauthorisedClientException e) {
			throw e;
		} catch (Exception e) {
			Throwable root = peel(e);
			UnknownChannelException uce = findCause(root, UnknownChannelException.class);
			if (uce != null) throw uce;
			UnauthorisedClientException uae = findCause(root, UnauthorisedClientException.class);
			if (uae != null) throw uae;
			UnknownIdentifierException uie = findCause(root, UnknownIdentifierException.class);
			if (uie != null) throw new UnknownClientException(uie);
			throw new RuntimeException(root);
		}
	}
}
