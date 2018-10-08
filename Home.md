Welcome to the kafka-note wiki!

kafka分布式消息队列：

1.概念（宏观描述）
	优势：相对于rabbitMQ，它天生就是分布式的，对集群更加支持。具有持久化和可靠性，没有牺牲性能。在允许丢消息的业务场景下，可以非ACK模式，提高性能。
	
	topic：自定义的一个队列
	broker：每个就是一台物理机，上面运行着 kafka server的一个实例
	partition：是topic的分片单位。叫分区，每个分区就是一个目录，在允许丢消息的业务场景下。
		多个分区是为了提高并发。
	replica/leader/follower：每个分区的消息不只一份，而在多个broker上冗余存储。这些副本就叫replica。在这些replica集合中需要选出一个leader，其他的为follower。
	producer策略：
		是否ack，0（不确认）,1（leader确认），all（所有的replica确认）。
		是否异步同步：异步性能高，需要配置缓冲区。
	consumer策略：
		push vs pull：选用pull。消费者自己控制速度。
		消费的confirm确认：server不维护消息的消费状态，而是引入了offset回退机制。消息会在broker中保留一个星期。这会引起重复消费的问题，需要消费方自己去解决。
	broker策略：
		消息顺序问题：所有发送的业务消息都用同一个key，保证在同一个partition分区中。
		
	消息的不重不漏：需要producer，server，consumer三者和业务方协调保证。kafka保证至少 一次。
	
2.Producer （线程安全）
	多线程异步发送：线程把消息存到本地的消息队列，然后后台线程sender循环异步发送，它发送前需要有metadata信息，即server中topic/partition-broker映射关系。谁是leader-follower。
	metadata的更新和读取：（线程安全）多个线程读，一个线程更新。
	metadata会有失效检查：发生各式各样的异常，数据不同步，都认为metadata可能出问题了，要求更新。
	
	metadata获取方式：Java NIO
		channel（对应一个fileDescription）：serversocketchannel，socketchannel
		buffer：缓冲区（java中除了bollean没有其他都有buffer结构）
		selector：网络事件的loop循环。不断轮询注册了的IO事件。
		selectionKey：每个Channel对应一个SelectionKey。每个selector上都有一系列的channel事件的集合。
		Reactor模式：主动模式，所谓主动，是指应用程序不断去轮询，问操作系统，IO是否就绪。Linux下的select/poll/epooll就属于主动模式，需要应用程序中有个循环，一直去poll。 
		epoll触发模式：LT(水平触发：缓冲区只要有数据或为空就触发）和 ET(边缘触发：缓冲区由空变成不空就触发）。看缓冲区的空间状态。
		connect事件：注册成功后就取消注册。
		read事件：注册成功了不注销，一直监听。
		write事件：每调用一次send，注册1次。send成功，取消注册
		
3.consumer（线程不安全）
	consumer Group：
		单播模式：一个topic一个group(多个consumer),会把不同partition分摊到不同consumer上。
			partition如果不指定，会自动分配。
		广播模式：一个topic多个group。
	消费确认： （两个offset，踩过坑）通常commited offset落后于consume offset
		consume offset：当前获取消息所在的offset
		committed offset：消费处理完毕，发送的commit offset。
		关键：如果consumer挂了之后，会从commited 		
			offset处开始消费，所以会有重复消费的情况，需要业务方做幂等处理。
		ACK策略：1-自动，2同步手动，3异步手动
		做到仅一次消费：业务方存offset，每次重启，利用seek函数定位到自己保存的offset。
	coordinator负载均衡：以前是基于ZK实现，现在取消了
		在一个group中，一个partition只能被一个consumer消费。所以partition数目>=consumer数目。再多的consumer也没有用。因为这样：1可以保证一个partition消息的顺序。2(topic, partition, consumer_group_id) – offset映射关系导致，不然offset的commit会冲突。
	partition分配：（partition的分配策略和分配结果其实是由client决定的）
		1.kafka集群会从broker集群中为每一个group找一个broker为coordinator，所以第一步获取协调者
		2.consumer发送join group请求，coordinator会指定该group中的一个consumer为leader，然后由leader分配partition（这样分配策略可有client的consumer自由定义，提高灵活性，server不用重新部署）
		3.SyncGroup，返回得到自己的partition，把信息发给coordinator。
	reblance机制：当coordinator变动，partition变动和consumer变动的时候。这个由HeartBeat心跳实现
	心跳检查：每个consumer定期给coordinator发消息。不用开启线程做心跳，而是结合delayQueue，当poll超时的时候就从queue中拿出来发出去。
		consumer认为coordinator挂了，从新发现coordinator + join group + sync Group：
		coordinator认为consumer挂了，会发消息给其他consumer，join group + sync Group
	fetcher：
		offset初始化问题：1手动seek，2请求server集群告知
		生成request请求，并返回结果。
	消费确认：手动 VS 自动
		
		
