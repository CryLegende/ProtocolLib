package com.comphenix.protocol.injector.netty.channel;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;

import com.comphenix.protocol.PacketType;
import com.comphenix.protocol.reflect.FuzzyReflection;
import com.comphenix.protocol.reflect.accessors.Accessors;
import com.comphenix.protocol.reflect.accessors.FieldAccessor;
import com.comphenix.protocol.reflect.accessors.MethodAccessor;
import com.comphenix.protocol.reflect.fuzzy.FuzzyFieldContract;
import com.comphenix.protocol.utility.MinecraftReflection;

import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.util.AttributeKey;

@SuppressWarnings("unchecked")
final class ChannelProtocolUtil {

    public static final BiFunction<Channel, PacketType.Sender, PacketType.Protocol> PROTOCOL_RESOLVER;

    /**
     * Since 1.20.5: the resolver reading the protocol from the de-/encoder, whose context an injector may keep (see
     * {@link NettyChannelInjector#getCurrentProtocol(PacketType.Sender)}); null on older versions.
     */
    static final Post1_20_5WrappedResolver HANDLER_RESOLVER;

    static {
        Class<?> networkManagerClass = MinecraftReflection.getNetworkManagerClass();
        List<Field> attributeKeys = FuzzyReflection.fromClass(networkManagerClass, true).getFieldList(FuzzyFieldContract.newBuilder()
                .typeExact(AttributeKey.class)
                .requireModifier(Modifier.STATIC)
                .declaringClassExactType(networkManagerClass)
                .build());

        BiFunction<Channel, PacketType.Sender, Object> baseResolver = null;
        Post1_20_5WrappedResolver handlerResolver = null;
        if (attributeKeys.isEmpty()) {
            // since 1.20.5 the protocol is stored as final field in de-/encoder
            handlerResolver = new Post1_20_5WrappedResolver();
            baseResolver = handlerResolver;
        } else if (attributeKeys.size() == 1) {
            // if there is only one attribute key we can assume it's the correct one (1.8 - 1.20.1)
            Object protocolKey = Accessors.getFieldAccessor(attributeKeys.get(0)).get(null);
            baseResolver = new Pre1_20_2DirectResolver((AttributeKey<Object>) protocolKey);
        } else if (attributeKeys.size() > 1) {
            // most likely 1.20.2+: 1 protocol key per protocol direction
            AttributeKey<Object> serverBoundKey = null;
            AttributeKey<Object> clientBoundKey = null;

            for (Field keyField : attributeKeys) {
                AttributeKey<Object> key = (AttributeKey<Object>) Accessors.getFieldAccessor(keyField).get(null);
                if (key.name().equals("protocol")) {
                    // legacy (pre 1.20.2 name) - fall back to the old behaviour
                    baseResolver = new Pre1_20_2DirectResolver(key);
                    break;
                }

                if (key.name().contains("protocol")) {
                    // one of the two protocol keys for 1.20.2
                    if (key.name().contains("server")) {
                        serverBoundKey = key;
                    } else {
                        clientBoundKey = key;
                    }
                }
            }

            if (baseResolver == null) {
                if ((serverBoundKey == null || clientBoundKey == null)) {
                    // neither pre 1.20.2 key nor 1.20.2+ keys are available
                    throw new ExceptionInInitializerError("Unable to resolve protocol state attribute keys");
                } else {
                    baseResolver = new Post1_20_2WrappedResolver(serverBoundKey, clientBoundKey);
                }
            }
        } else {
            throw new ExceptionInInitializerError("Unable to resolve protocol state attribute key(s)");
        }

        // decorate the base resolver by wrapping its return value into our packet type value
        PROTOCOL_RESOLVER = baseResolver.andThen(protocol -> PacketType.Protocol.fromVanilla((Enum<?>) protocol));
        HANDLER_RESOLVER = handlerResolver;
    }

    private static final class Pre1_20_2DirectResolver implements BiFunction<Channel, PacketType.Sender, Object> {

        private final AttributeKey<Object> attributeKey;

        public Pre1_20_2DirectResolver(AttributeKey<Object> attributeKey) {
            this.attributeKey = attributeKey;
        }

        @Override
        public Object apply(Channel channel, PacketType.Sender sender) {
            return channel.attr(this.attributeKey).get();
        }
    }

    private static final class Post1_20_2WrappedResolver implements BiFunction<Channel, PacketType.Sender, Object> {

        private final AttributeKey<Object> serverBoundKey;
        private final AttributeKey<Object> clientBoundKey;

        // lazy initialized when needed
        private FieldAccessor protocolAccessor;

        public Post1_20_2WrappedResolver(AttributeKey<Object> serverBoundKey, AttributeKey<Object> clientBoundKey) {
            this.serverBoundKey = serverBoundKey;
            this.clientBoundKey = clientBoundKey;
        }

        @Override
        public Object apply(Channel channel, PacketType.Sender sender) {
            AttributeKey<Object> key = this.getKeyForSender(sender);
            Object codecData = channel.attr(key).get();
            if (codecData == null) {
                return null;
            }

            FieldAccessor protocolAccessor = this.getProtocolAccessor(codecData.getClass());
            return protocolAccessor.get(codecData);
        }

        private AttributeKey<Object> getKeyForSender(PacketType.Sender sender) {
            switch (sender) {
                case SERVER:
                    return this.clientBoundKey;
                case CLIENT:
                    return this.serverBoundKey;
                default:
                    throw new IllegalArgumentException("Illegal packet sender " + sender.name());
            }
        }

        private FieldAccessor getProtocolAccessor(Class<?> codecClass) {
            if (this.protocolAccessor == null) {
                Class<?> enumProtocolClass = MinecraftReflection.getEnumProtocolClass();
                this.protocolAccessor = Accessors.getFieldAccessor(codecClass, enumProtocolClass, true);
            }

            return this.protocolAccessor;
        }
    }

    /**
     * Since 1.20.5 the protocol is stored as final field in de-/encoder
     */
    static final class Post1_20_5WrappedResolver implements BiFunction<Channel, PacketType.Sender, Object> {

        // lazy initialized when needed
        private Function<Object, Object> serverProtocolAccessor;
        private Function<Object, Object> clientProtocolAccessor;
        private volatile Class<? extends ChannelHandler> serverHandlerClass;
        private volatile Class<? extends ChannelHandler> clientHandlerClass;

        @Override
        public Object apply(Channel channel, PacketType.Sender sender) {
            ChannelHandlerContext handlerContext = this.context(channel, sender);
            if (handlerContext == null) {
                return null;
            }

            return this.protocol(handlerContext, sender);
        }

        /**
         * The context of the de-/encoder holding the protocol of a direction, null when the pipeline has none.
         */
        ChannelHandlerContext context(Channel channel, PacketType.Sender sender) {
            return channel.pipeline().context(this.handlerClass(sender));
        }

        /**
         * The vanilla protocol held by the handler of a context given by {@link #context(Channel, PacketType.Sender)}:
         * a final field of the handler, the same for as long as the handler lives.
         */
        Object protocol(ChannelHandlerContext handlerContext, PacketType.Sender sender) {
            Function<Object, Object> protocolAccessor = this.getProtocolAccessor(this.handlerClass(sender), sender);
            return protocolAccessor.apply(handlerContext.handler());
        }

        private Class<? extends ChannelHandler> handlerClass(PacketType.Sender sender) {
            // the classes are looked up once, not at each packet
            Class<? extends ChannelHandler> handlerClass = sender == PacketType.Sender.SERVER ? this.serverHandlerClass : this.clientHandlerClass;
            if (handlerClass == null) {
                handlerClass = this.getHandlerClass(sender).asSubclass(ChannelHandler.class);
                if (sender == PacketType.Sender.SERVER) {
                    this.serverHandlerClass = handlerClass;
                } else {
                    this.clientHandlerClass = handlerClass;
                }
            }
            return handlerClass;
        }

        private Function<Object, Object> getProtocolAccessor(Class<?> codecHandler, PacketType.Sender sender) {
            switch (sender) {
                case SERVER:
                    if (this.serverProtocolAccessor == null) {
                        this.serverProtocolAccessor = getProtocolAccessor(codecHandler);
                    }
                    return this.serverProtocolAccessor;
                case CLIENT:
                    if (this.clientProtocolAccessor == null) {
                        this.clientProtocolAccessor = getProtocolAccessor(codecHandler);
                    }
                    return this.clientProtocolAccessor;
                default:
                    throw new IllegalArgumentException("Illegal packet sender " + sender.name());
            }
        }

        private Class<?> getHandlerClass(PacketType.Sender sender) {
            switch (sender) {
                case SERVER:
                    return MinecraftReflection.getMinecraftClass("network.PacketEncoder");
                case CLIENT:
                    return MinecraftReflection.getMinecraftClass("network.PacketDecoder");
                default:
                    throw new IllegalArgumentException("Illegal packet sender " + sender.name());
            }
        }

        private Function<Object, Object> getProtocolAccessor(Class<?> codecHandler) {
            Class<?> protocolInfoClass = MinecraftReflection.getProtocolInfoClass();

            MethodAccessor protocolAccessor = Accessors.getMethodAccessor(FuzzyReflection
                    .fromClass(protocolInfoClass).getMethodByReturnTypeAndParameters("id",
                            MinecraftReflection.getEnumProtocolClass(), new Class[0]));

            FieldAccessor protocolInfoAccessor = Accessors.getFieldAccessor(codecHandler, protocolInfoClass, true);

            // get ProtocolInfo from handler and get EnumProtocol of ProtocolInfo
            return (handler) -> {
                Object protocolInfo = protocolInfoAccessor.get(handler);
                return protocolAccessor.invoke(protocolInfo);
            };
        }
    }
}
