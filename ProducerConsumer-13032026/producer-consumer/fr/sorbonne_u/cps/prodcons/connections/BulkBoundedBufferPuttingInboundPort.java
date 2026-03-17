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
import fr.sorbonne_u.components.interfaces.OfferedCI;
import fr.sorbonne_u.components.ports.AbstractInboundPort;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI;
import fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingI;
import fr.sorbonne_u.exceptions.PreconditionException;

// -----------------------------------------------------------------------------
/**
 * The class <code>BulkBoundedBufferPuttingInboundPort</code> implements an
 * inbound port offering the component interface
 * {@code BulkBoundedBufferPuttingCI<T>}.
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
 * <p>Created on : 2026-02-27</p>
 * 
 * @author	<a href="mailto:Jacques.Malenfant@lip6.fr">Jacques Malenfant</a>
 */
public class			BulkBoundedBufferPuttingInboundPort<T>
extends		AbstractInboundPort
implements	BulkBoundedBufferPuttingCI<T>
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	private static final long serialVersionUID = 1L;

	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	/**
	 * create and initialise an inbound port with an automatically generated URI.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code owner != null}
	 * pre	{@code owner instanceof BulkBoundedBufferPuttingI}
	 * post	{@code !isDestroyed()}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code owner.isPortExisting(getPortURI())}
	 * post	{@code getImplementedInterface().equals(BulkBoundedBufferPuttingCI.class)}
	 * </pre>
	 *
	 * @param owner			component that owns this port.
	 * @throws Exception	<i>to do</i>.
	 */
	public				BulkBoundedBufferPuttingInboundPort(ComponentI owner)
	throws Exception
	{
		this(BulkBoundedBufferPuttingCI.class, owner);
	}

	/**
	 * create and initialise an inbound port with a given URI.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * pre	{@code owner != null}
	 * pre	{@code owner instanceof BulkBoundedBufferPuttingI}
	 * pre	{@code !owner.isPortExisting(uri)}
	 * post	{@code !isDestroyed()}
	 * post	{@code getPortURI().equals(uri)}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code getImplementedInterface().equals(BulkBoundedBufferPuttingCI.class)}
	 * post	{@code owner.isPortExisting(uri)}
	 * </pre>
	 *
	 * @param uri			unique identifier of the port.
	 * @param owner			component that owns this port.
	 * @throws Exception	<i>to do</i>.
	 */
	public				BulkBoundedBufferPuttingInboundPort(
		String uri,
		ComponentI owner
		) throws Exception
	{
		this(uri, BulkBoundedBufferPuttingCI.class, owner);
	}

	/**
	 * create and initialise an inbound port with a generated URI and given
	 * plug-in and executor service URI.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code owner != null}
	 * pre	{@code owner instanceof BulkBoundedBufferPuttingI}
	 * pre	{@code pluginURI == null || owner.isInstalled(pluginURI)}
	 * post	{@code !isDestroyed()}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code getImplementedInterface().equals(BulkBoundedBufferPuttingCI.class)}
	 * </pre>
	 *
	 * @param owner			component that owns this port.
	 * @param pluginURI		URI of the plug-in to be called in the owner or null if none.
	 * @throws Exception	<i>to do</i>.
	 */
	public				BulkBoundedBufferPuttingInboundPort(
		ComponentI owner,
		String pluginURI
		) throws Exception
	{
		this(BulkBoundedBufferPuttingCI.class, owner, pluginURI);
	}

	/**
	 * create and initialise an inbound port with a given URI and given plug-in
	 * and executor service URI.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * pre	{@code owner != null}
	 * pre	{@code owner instanceof BulkBoundedBufferPuttingI}
	 * pre	{@code !owner.isPortExisting(uri)}
	 * pre	{@code pluginURI == null || owner.isInstalled(pluginURI)}
	 * post	{@code !isDestroyed()}
	 * post	{@code getPortURI().equals(uri)}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code getImplementedInterface().equals(BulkBoundedBufferPuttingCI.class)}
	 * post	{@code owner.isPortExisting(uri)}
	 * </pre>
	 *
	 * @param uri			unique identifier of the port.
	 * @param owner			component that owns this port.
	 * @param pluginURI		URI of the plug-in to be called in the owner or null if none.
	 * @throws Exception	<i>to do</i>.
	 */
	public				BulkBoundedBufferPuttingInboundPort(
		String uri,
		ComponentI owner,
		String pluginURI
		) throws Exception
	{
		this(uri, BulkBoundedBufferPuttingCI.class, owner, pluginURI);
	}

	/**
	 * create and initialise an inbound port with an automatically generated URI.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code owner != null}
	 * pre	{@code owner instanceof BulkBoundedBufferPuttingI}
	 * pre	{@code implementedInterface != null}
	 * pre	{@code implementedInterface.isAssignableFrom(getClass())}
	 * pre	{@code BulkBoundedBufferPuttingCI.class.isAssignableFrom(implementedInterface)}
	 * post	{@code !isDestroyed()}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code getImplementedInterface().equals(implementedInterface)}
	 * post	{@code owner.isPortExisting(getPortURI())}
	 * </pre>
	 *
	 * @param implementedInterface	interface implemented by this port.
	 * @param owner					component that owns this port.
	 * @throws Exception 			<i>to do</i>.
	 */
	public				BulkBoundedBufferPuttingInboundPort(
		Class<? extends OfferedCI> implementedInterface, 
		ComponentI owner
		) throws Exception
	{
		super(implementedInterface, owner);

		// Preconditions checking
		assert	BulkBoundedBufferPuttingCI.class.isAssignableFrom(
														implementedInterface) :
				new PreconditionException(
						"BulkBoundedBufferPuttingCI.class.isAssignableFrom("
						+ "implementedInterface)");
		assert	owner instanceof BulkBoundedBufferPuttingI :
				new PreconditionException(
						"owner instanceof BulkBoundedBufferPuttingI");
	}

	/**
	 * create and initialise an inbound port with a given URI.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * pre	{@code owner != null}
	 * pre	{@code owner instanceof BulkBoundedBufferPuttingI}
	 * pre	{@code implementedInterface != null}
	 * pre	{@code !owner.isPortExisting(uri)}
	 * pre	{@code implementedInterface.isAssignableFrom(getClass())}
	 * pre	{@code BulkBoundedBufferPuttingCI.class.isAssignableFrom(implementedInterface)}
	 * post	{@code !isDestroyed()}
	 * post	{@code getPortURI().equals(uri)}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code getImplementedInterface().equals(implementedInterface)}
	 * post	{@code owner.isPortExisting(uri)}
	 * </pre>
	 *
	 * @param uri					unique identifier of the port.
	 * @param implementedInterface	interface implemented by this port.
	 * @param owner					component that owns this port.
	 * @throws Exception 			<i>to do</i>.
	 */
	public				BulkBoundedBufferPuttingInboundPort(
		String uri,
		Class<? extends OfferedCI> implementedInterface,
		ComponentI owner
		) throws Exception
	{
		super(uri, implementedInterface, owner);

		// Preconditions checking
		assert	BulkBoundedBufferPuttingCI.class.isAssignableFrom(
														implementedInterface) :
				new PreconditionException(
						"BulkBoundedBufferPuttingCI.class.isAssignableFrom("
						+ "implementedInterface)");
		assert	owner instanceof BulkBoundedBufferPuttingI :
				new PreconditionException(
						"owner instanceof BulkBoundedBufferPuttingI");
	}

	/**
	 * create and initialise an inbound port with a generated URI and given
	 * plug-in and executor service URI.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code owner != null}
	 * pre	{@code owner instanceof BulkBoundedBufferPuttingI}
	 * pre	{@code implementedInterface != null}
	 * pre	{@code implementedInterface.isAssignableFrom(getClass())}
	 * pre	{@code BulkBoundedBufferPuttingCI.class.isAssignableFrom(implementedInterface)}
	 * pre	{@code pluginURI == null || owner.isInstalled(pluginURI)}
	 * post	{@code !isDestroyed()}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code getImplementedInterface().equals(implementedInterface)}
	 * </pre>
	 *
	 * @param implementedInterface	interface implemented by this port.
	 * @param owner					component that owns this port.
	 * @param pluginURI				URI of the plug-in to be called in the owner or null if none.
	 * @throws Exception 			<i>to do</i>.
	 */
	public				BulkBoundedBufferPuttingInboundPort(
		Class<? extends OfferedCI> implementedInterface,
		ComponentI owner,
		String pluginURI
		) throws Exception
	{
		super(implementedInterface, owner, pluginURI, false, null);

		// Preconditions checking
		assert	BulkBoundedBufferPuttingCI.class.isAssignableFrom(
														implementedInterface) :
				new PreconditionException(
						"BulkBoundedBufferPuttingCI.class.isAssignableFrom("
						+ "implementedInterface)");
		assert	owner instanceof BulkBoundedBufferPuttingI :
				new PreconditionException(
						"owner instanceof BulkBoundedBufferPuttingI");
	}

	/**
	 * create and initialise an inbound port with a given URI and given plug-in
	 * and executor service URI.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code uri != null && !uri.isEmpty()}
	 * pre	{@code owner != null}
	 * pre	{@code owner instanceof BulkBoundedBufferPuttingI}
	 * pre	{@code implementedInterface != null}
	 * pre	{@code !owner.isPortExisting(uri)}
	 * pre	{@code implementedInterface.isAssignableFrom(getClass())}
	 * pre	{@code BulkBoundedBufferPuttingCI.class.isAssignableFrom(implementedInterface)}
	 * pre	{@code pluginURI == null || owner.isInstalled(pluginURI)}
	 * post	{@code !isDestroyed()}
	 * post	{@code getPortURI().equals(uri)}
	 * post	{@code getOwner().equals(owner)}
	 * post	{@code getImplementedInterface().equals(implementedInterface)}
	 * post	{@code owner.isPortExisting(uri)}
	 * </pre>
	 *
	 * @param uri					unique identifier of the port.
	 * @param implementedInterface	interface implemented by this port.
	 * @param owner					component that owns this port.
	 * @param pluginURI				URI of the plug-in to be called in the owner or null if none.
	 * @throws Exception 			<i>to do</i>.
	 */
	public				BulkBoundedBufferPuttingInboundPort(
		String uri,
		Class<? extends OfferedCI> implementedInterface,
		ComponentI owner,
		String pluginURI
		) throws Exception
	{
		super(uri, implementedInterface, owner, pluginURI, false, null);

		// Preconditions checking
		assert	BulkBoundedBufferPuttingCI.class.isAssignableFrom(implementedInterface) :
				new PreconditionException(
						"BulkBoundedBufferPuttingCI.class.isAssignableFrom("
						+ "implementedInterface)");
		assert	owner instanceof BulkBoundedBufferPuttingI :
				new PreconditionException(
						"owner instanceof BulkBoundedBufferPuttingI");
	}

	// -------------------------------------------------------------------------
	// Methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI#capacity()
	 */
	@SuppressWarnings("unchecked")
	@Override
	public int			capacity() throws Exception
	{
		// passive component
		return ((BulkBoundedBufferPuttingI<T>)this.getOwner()).capacity();
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI#clear()
	 */
	@SuppressWarnings("unchecked")
	@Override
	public void			clear() throws Exception
	{
		((BulkBoundedBufferPuttingI<T>)this.getOwner()).clear();
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI#size()
	 */
	@SuppressWarnings("unchecked")
	@Override
	public int			size() throws Exception
	{
		return ((BulkBoundedBufferPuttingI<T>)this.getOwner()).size();
	}

	/**
	 * @see fr.sorbonne_u.cps.prodcons.interfaces.BulkBoundedBufferPuttingCI#put(java.lang.Object)
	 */
	@SuppressWarnings("unchecked")
	@Override
	public void			put(T element) throws Exception
	{
		((BulkBoundedBufferPuttingI<T>)this.getOwner()).put(element);
	}
}
// -----------------------------------------------------------------------------
