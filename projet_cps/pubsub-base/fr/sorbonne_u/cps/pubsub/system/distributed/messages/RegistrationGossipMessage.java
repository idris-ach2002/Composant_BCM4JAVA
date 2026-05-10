package fr.sorbonne_u.cps.pubsub.system.distributed.messages;

import java.time.Instant;

import fr.sorbonne_u.cps.gossip.interfaces.GossipMessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.system.distributed.DistributedBroker;

/**
 * The class <code>RegistrationGossipMessage</code> implements one component of the CPS publish/subscribe application.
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
public class RegistrationGossipMessage extends AbstractDistributedGossipMessage {
	/**
	 * Serialization identifier used to preserve binary compatibility.
	 */
	private static final long serialVersionUID = 1L;

	/**
	 * The enumeration <code>Kind</code> documents the role played by this type
	 * in the CPS component-based publish/subscribe application.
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
	public static enum Kind { REGISTER, MODIFY_SERVICE_CLASS, UNREGISTER }

	/**
	 * Registration operation propagated to neighbouring brokers.
	 */
	public final Kind kind;
	/**
	 * Reception URI of the client whose state is propagated.
	 */
	public final String clientReceptionURI;
	/**
	 * Client class propagated so remote brokers apply the same privileges.
	 */
	public final RegistrationClass registrationClass;

	/**
	 * Create an instance of <code>RegistrationGossipMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code emitterURI != null && !emitterURI.isEmpty()}
	 * pre	{@code clientReceptionURI != null && !clientReceptionURI.isEmpty()}
	 * pre	{@code registrationClass != null}
	 * post	{@code this.kind == kind}
	 * post	{@code this.clientReceptionURI == clientReceptionURI}
	 * post	{@code this.registrationClass == registrationClass}
	 * </pre>
	 *
	 * @param emitterURI	the emitter uri used by this operation.
	 * @param kind	the kind used by this operation.
	 * @param clientReceptionURI	the client reception uri used by this operation.
	 * @param registrationClass	the registration class used by this operation.
	 */
	public RegistrationGossipMessage(String emitterURI, Kind kind, String clientReceptionURI, RegistrationClass registrationClass) {
		super(emitterURI);
		this.kind = kind;
		this.clientReceptionURI = clientReceptionURI;
		this.registrationClass = registrationClass;
	}

	/**
	 * Create an instance of <code>RegistrationGossipMessage</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code gossipMessageURI != null && !gossipMessageURI.isEmpty()}
	 * pre	{@code timestamp != null}
	 * pre	{@code emitterURI != null && !emitterURI.isEmpty()}
	 * pre	{@code clientReceptionURI != null && !clientReceptionURI.isEmpty()}
	 * pre	{@code registrationClass != null}
	 * post	{@code this.kind == kind}
	 * post	{@code this.clientReceptionURI == clientReceptionURI}
	 * post	{@code this.registrationClass == registrationClass}
	 * </pre>
	 *
	 * @param gossipMessageURI	the gossip message uri used by this operation.
	 * @param timestamp	the timestamp used by this operation.
	 * @param emitterURI	the emitter uri used by this operation.
	 * @param kind	the kind used by this operation.
	 * @param clientReceptionURI	the client reception uri used by this operation.
	 * @param registrationClass	the registration class used by this operation.
	 */
	protected RegistrationGossipMessage(String gossipMessageURI, Instant timestamp, String emitterURI,
			Kind kind, String clientReceptionURI, RegistrationClass registrationClass) {
		super(gossipMessageURI, timestamp, emitterURI);
		this.kind = kind;
		this.clientReceptionURI = clientReceptionURI;
		this.registrationClass = registrationClass;
	}

	/**
	 * Implementation of the inherited <code>accept</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	the message has been dispatched to the visitor broker.
	 * </pre>
	 *
	 * @param visitor	the visitor used by this operation.
	 */
	@Override
    public void accept(DistributedBroker visitor) {
        visitor.dispatchGossipMessage(this);
    }

	/**
	 * Implementation of the inherited <code>copyWithNewEmitterURI</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code newGossipEmitterURI != null && !newGossipEmitterURI.isEmpty()}
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @param newGossipEmitterURI	the new gossip emitter uri used by this operation.
	 * @return	the result produced by this operation.
	 */
	@Override
	public GossipMessageI copyWithNewEmitterURI(String newGossipEmitterURI) {
		return new RegistrationGossipMessage(this.gossipMessageURI, this.timestamp, newGossipEmitterURI,
				this.kind, this.clientReceptionURI, this.registrationClass);
	}
}
