package fr.sorbonne_u.cps.prodcons.connections;

// Copyright Jacques Malenfant, Sorbonne Universite.
// Jacques.Malenfant@lip6.fr
//
// This software is a computer program whose purpose is to provide a
// basic component programming model to program with components
// distributed applications in the Java programming language.
//
// This software is governed by the CeCILL-C license under French law and
// abiding by the rules of distribution of free software.  You can use,
// modify and/ or redistribute the software under the terms of the
// CeCILL-C license as circulated by CEA, CNRS and INRIA at the following
// URL "http://www.cecill.info".
//
// As a counterpart to the access to the source code and  rights to copy,
// modify and redistribute granted by the license, users are provided only
// with a limited warranty  and the software's author,  the holder of the
// economic rights,  and the successive licensors  have only  limited
// liability. 
//
// In this respect, the user's attention is drawn to the risks associated
// with loading,  using,  modifying and/or developing or reproducing the
// software by the user in light of its specific status of free software,
// that may mean  that it is complicated to manipulate,  and  that  also
// therefore means  that it is reserved for developers  and  experienced
// professionals having in-depth computer knowledge. Users are therefore
// encouraged to load and test the software's suitability as regards their
// requirements in conditions enabling the security of their systems and/or 
// data to be ensured and,  more generally, to use and operate it in the 
// same conditions as regards security. 
//
// The fact that you are presently reading this means that you have had
// knowledge of the CeCILL-C license and that you accept its terms.

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.components.interfaces.RequiredCI;
import fr.sorbonne_u.components.ports.AbstractOutboundPort;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingCI;
import fr.sorbonne_u.exceptions.PostconditionException;
import fr.sorbonne_u.exceptions.PreconditionException;

// -----------------------------------------------------------------------------
/**
 * The class <code>BulkBoundedBufferTakingOutboundPort</code> implements an
 * outbound port requiring the component interface
 * {@code BulkBoundedBufferTakingCI<T>}.
 *
 * <p><strong>Description</strong></p>
 * 
 * <p><strong>Implementation Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p><strong>Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p>Created on : 2026-03-03</p>
 * 
 * @author	<a href="mailto:Jacques.Malenfant@lip6.fr">Jacques Malenfant</a>
 */
public class			BulkBoundedBufferTakingOutboundPort<T>
extends		AbstractOutboundPort
implements	BulkBoundedBufferTakingCI<T>
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	private static final long serialVersionUID = 1L;

	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	/**
	 * create and initialise outbound ports.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code owner != null}
	 * post	{@code !isDestroyed()}
	 * post	{@code getImplementedInterface().equals(BulkBoundedBufferTakingCI.class)}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code !connected()}
	 * post {@code !isRemotelyConnected()}
	 * post	{@code owner.isPortExisting(getPortURI())}
	 * </pre>
	 *
	 * @param owner			component that owns this port.
	 * @throws Exception	<i>to do</i>.
	 */
	public				BulkBoundedBufferTakingOutboundPort(ComponentI owner)
	throws Exception
	{
		this(BulkBoundedBufferTakingCI.class, owner);

		// Postconditions checking
		assert	getImplementedInterface().equals(
											BulkBoundedBufferTakingCI.class) :
				new PostconditionException(
						"getImplementedInterface().equals("
						+ "BulkBoundedBufferTakingCI.class)");
	}

	/**
	 * create and initialise outbound ports, with a given URI.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code owner != null}
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * pre	{@code !owner.isPortExisting(uri)}
	 * post	{@code !isDestroyed()}
	 * post	{@code getImplementedInterface().equals(BulkBoundedBufferTakingCI.class)}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code getPortURI().equals(uri)}
	 * post	{@code !connected()}
	 * post {@code !isRemotelyConnected()}
	 * post	{@code owner.isPortExisting(uri)}
	 * </pre>
	 *
	 * @param uri			unique identifier of the port.
	 * @param owner			component that owns this port.
	 * @throws Exception 	<i>to do</i>.
	 */
	public				BulkBoundedBufferTakingOutboundPort(
		String uri,
		ComponentI owner
		) throws Exception
	{
		super(uri, BulkBoundedBufferTakingCI.class, owner);

		// Postconditions checking
		assert	getImplementedInterface().equals(
											BulkBoundedBufferTakingCI.class) :
				new PostconditionException(
						"getImplementedInterface().equals("
						+ "BulkBoundedBufferTakingCI.class)");
	}

	/**
	 * create and initialise outbound ports.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code owner != null && implementedInterface != null}
	 * pre	{@code implementedInterface.isAssignableFrom(getClass())}
	 * pre	{@code BulkBoundedBufferTakingCI.class.isAssignableFrom(implementedInterface)}
	 * post	{@code !isDestroyed()}
	 * post	{@code getImplementedInterface().equals(implementedInterface)}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code !connected()}
	 * post {@code !isRemotelyConnected()}
	 * post	{@code owner.isPortExisting(getPortURI())}
	 * </pre>
	 *
	 * @param implementedInterface	interface implemented by this port.
	 * @param owner					component that owns this port.
	 * @throws Exception			<i>to do</i>.
	 */
	public				BulkBoundedBufferTakingOutboundPort(
		Class<? extends RequiredCI> implementedInterface,
		ComponentI owner
		) throws Exception
	{
		super(implementedInterface, owner);

		// Preconditions checking
		assert	BulkBoundedBufferTakingCI.class.isAssignableFrom(
														implementedInterface) :
				new PreconditionException(
						"BulkBoundedBufferTakingCI.class.isAssignableFrom("
						+ "implementedInterface)");
	}

	/**
	 * create and initialise outbound ports, with a given URI.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code owner != null && implementedInterface != null}
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * pre	{@code !owner.isPortExisting(uri)}
	 * pre	{@code implementedInterface.isAssignableFrom(getClass())}
	 * pre	{@code BulkBoundedBufferTakingCI.class.isAssignableFrom(implementedInterface)}
	 * post	{@code !isDestroyed()}
	 * post	{@code getImplementedInterface().equals(implementedInterface)}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code getPortURI().equals(uri)}
	 * post	{@code !connected()}
	 * post {@code !isRemotelyConnected()}
	 * post	{@code owner.isPortExisting(uri)}
	 * </pre>
	 *
	 * @param uri					unique identifier of the port.
	 * @param implementedInterface	interface implemented by this port.
	 * @param owner					component that owns this port.
	 * @throws Exception 			<i>to do</i>.
	 */
	public				BulkBoundedBufferTakingOutboundPort(
		String uri,
		Class<? extends RequiredCI> implementedInterface,
		ComponentI owner
		) throws Exception
	{
		super(uri, implementedInterface, owner);

		// Preconditions checking
		assert	BulkBoundedBufferTakingCI.class.isAssignableFrom(
														implementedInterface) :
				new PreconditionException(
						"BulkBoundedBufferTakingCI.class.isAssignableFrom("
						+ "implementedInterface)");
	}

	// -------------------------------------------------------------------------
	// Methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingCI#bulkSize()
	 */
	@SuppressWarnings("unchecked")
	@Override
	public int			bulkSize() throws Exception
	{
		return ((BulkBoundedBufferTakingCI<T>)this.getConnector()).bulkSize();
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingCI#clear()
	 */
	@SuppressWarnings("unchecked")
	@Override
	public void			clear() throws Exception
	{
		((BulkBoundedBufferTakingCI<T>)this.getConnector()).clear();
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingCI#size()
	 */
	@SuppressWarnings("unchecked")
	@Override
	public int			size() throws Exception
	{
		return ((BulkBoundedBufferTakingCI<T>)this.getConnector()).size();
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferTakingCI#take()
	 */
	@SuppressWarnings("unchecked")
	@Override
	public T[]			take() throws Exception
	{
		return ((BulkBoundedBufferTakingCI<T>)this.getConnector()).take();
	}
}
// -----------------------------------------------------------------------------
