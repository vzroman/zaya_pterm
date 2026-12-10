-module(zaya_pterm_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(POOL_PARAMS, #{
  pool => #{
    pool_size => 1,
    batch_size => 4
  }
}).

%% Must match ?BYPASS_BATCH_SIZE in zaya_pterm.erl
-define(BYPASS_BATCH_SIZE, 100).

-export([
  all/0,
  groups/0,
  init_per_suite/1,
  end_per_suite/1,
  init_per_group/2,
  end_per_group/2,
  init_per_testcase/2,
  end_per_testcase/2
]).

-export([
  default_pool_created_test/1,
  service_api_and_info_test/1,
  low_level_api_test/1,
  write_bypass_threshold_test/1,
  delete_bypass_threshold_test/1,
  iterator_navigation_test/1,
  find_query_variants_test/1,
  fold_and_copy_test/1,
  dump_batch_and_pool_batch_test/1,
  transaction_api_test/1,
  commit_bypass_threshold_test/1,
  prepare_rollback_roundtrip_test/1,
  prepare_rollback_unchanged_write_test/1,
  is_persistent_test/1,
  failed_update_releases_lock_test/1,
  concurrent_write_callers_test/1,
  concurrent_mixed_size_callers_test/1
]).

all()->
  [
    default_pool_created_test,
    {group, pool_mode},
    {group, direct_mode}
  ].

groups()->
  Tests = mode_tests(),
  [
    {pool_mode, [sequence], Tests},
    {direct_mode, [sequence], Tests}
  ].

mode_tests()->
  [
    service_api_and_info_test,
    low_level_api_test,
    write_bypass_threshold_test,
    delete_bypass_threshold_test,
    iterator_navigation_test,
    find_query_variants_test,
    fold_and_copy_test,
    dump_batch_and_pool_batch_test,
    transaction_api_test,
    commit_bypass_threshold_test,
    prepare_rollback_roundtrip_test,
    prepare_rollback_unchanged_write_test,
    is_persistent_test,
    failed_update_releases_lock_test,
    concurrent_write_callers_test,
    concurrent_mixed_size_callers_test
  ].

init_per_suite(Config)->
  {ok, _Apps} = application:ensure_all_started(zaya_pterm),
  Config.

end_per_suite(_Config)->
  ok = application:stop(zaya_pterm),
  ok.

init_per_group(pool_mode, Config)->
  [{mode, pool}, {backend_params, ?POOL_PARAMS} | Config];
init_per_group(direct_mode, Config)->
  [{mode, direct}, {backend_params, #{pool => disabled}} | Config];
init_per_group(_Group, Config)->
  Config.

end_per_group(_Group, _Config)->
  ok.

init_per_testcase(_TestCase, Config)->
  Config.

end_per_testcase(_TestCase, _Config)->
  ok.

default_pool_created_test(_Config)->
  Ref1 = zaya_pterm:create(#{}),
  try
    assert_default_pool_ref(Ref1),
    ok = zaya_pterm:write(Ref1, [{default_create, ok}]),
    ?assertEqual([{default_create, ok}], zaya_pterm:read(Ref1, [default_create]))
  after
    ok = zaya_pterm:close(Ref1)
  end,

  Ref2 = zaya_pterm:open(#{}),
  try
    assert_default_pool_ref(Ref2),
    ?assertEqual([], zaya_pterm:read(Ref2, [default_open]))
  after
    ok = zaya_pterm:close(Ref2)
  end.

service_api_and_info_test(Config)->
  Params = backend_params(Config),
  ?assertEqual(ok, zaya_pterm:remove(Params)),

  Ref1 = zaya_pterm:create(Params),
  try
    assert_mode_ref(Config, Ref1),
    ?assertEqual(undefined, zaya_pterm:first(Ref1)),
    ?assertEqual(undefined, zaya_pterm:last(Ref1)),
    ok = zaya_pterm:write(Ref1, [{service_key, service_value}]),
    ?assert(zaya_pterm:get_size(Ref1) > 0)
  after
    ok = zaya_pterm:close(Ref1)
  end,

  Ref2 = zaya_pterm:open(Params),
  try
    assert_mode_ref(Config, Ref2),
    ?assertEqual([], zaya_pterm:read(Ref2, [service_key]))
  after
    ok = zaya_pterm:close(Ref2)
  end,

  ?assertEqual(ok, zaya_pterm:remove(Params)).

low_level_api_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm:write(Ref, sample_records()),
      ?assertEqual(
        [{5, five}, {1, one}, {3, three}],
        zaya_pterm:read(Ref, [5, 1, 99, 3])
      ),

      ok = zaya_pterm:write(Ref, []),
      ok = zaya_pterm:delete(Ref, [3, 42]),
      ?assertEqual(
        #{1 => one, 5 => five, 7 => seven},
        read_map(Ref, [1, 5, 7])
      ),

      ok = zaya_pterm:delete(Ref, []),
      ?assertEqual([], zaya_pterm:read(Ref, [3, 42]))
    end
  ).

write_bypass_threshold_test(Config)->
  Stored = with_ref(
    Config,
    fun(Ref)->
      [
        begin
          KVs = [{{Size, Index}, Index} || Index <- lists:seq(1, Size)],
          ?assertEqual(
            expected_pool_calls(Config, Size),
            pool_calls(fun()-> ok = zaya_pterm:write(Ref, KVs) end)
          ),
          ?assertEqual(KVs, zaya_pterm:read(Ref, keys(KVs)))
        end
       || Size <- threshold_sizes()
      ],
      zaya_pterm:find(Ref, #{})
    end
  ),
  ?assertEqual(lists:sum(threshold_sizes()), length(Stored)).

delete_bypass_threshold_test(Config)->
  Stored = with_ref(
    Config,
    fun(Ref)->
      [
        begin
          Keys = [{Size, Index} || Index <- lists:seq(1, Size)],
          Kept = [{{Size, kept}, kept}],
          ok = zaya_pterm:write(Ref, Kept ++ [{Key, value} || Key <- Keys]),
          ?assertEqual(
            expected_pool_calls(Config, Size),
            pool_calls(fun()-> ok = zaya_pterm:delete(Ref, Keys) end)
          ),
          ?assertEqual(Kept, zaya_pterm:read(Ref, keys(Kept) ++ Keys))
        end
       || Size <- threshold_sizes()
      ],
      zaya_pterm:find(Ref, #{})
    end
  ),
  ?assertEqual(length(threshold_sizes()), length(Stored)).

iterator_navigation_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ?assertEqual(undefined, zaya_pterm:first(Ref)),
      ?assertEqual(undefined, zaya_pterm:last(Ref)),
      ?assertEqual(undefined, zaya_pterm:next(Ref, 1)),
      ?assertEqual(undefined, zaya_pterm:prev(Ref, 1)),

      ok = zaya_pterm:write(Ref, sample_records()),
      ?assertEqual({1, one}, zaya_pterm:first(Ref)),
      ?assertEqual({7, seven}, zaya_pterm:last(Ref)),
      ?assertEqual({3, three}, zaya_pterm:next(Ref, 1)),
      ?assertEqual({3, three}, zaya_pterm:next(Ref, 2)),
      ?assertEqual(undefined, zaya_pterm:next(Ref, 7)),
      ?assertEqual({5, five}, zaya_pterm:prev(Ref, 7)),
      ?assertEqual({5, five}, zaya_pterm:prev(Ref, 6)),
      ?assertEqual(undefined, zaya_pterm:prev(Ref, 1))
    end
  ).

find_query_variants_test(Config)->
  MSAtLeastThree = [{{'$1', '$2'}, [{'>=', '$1', 3}], ['$_']}],
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm:write(Ref, sample_records()),
      ?assertEqual(sample_records(), zaya_pterm:find(Ref, #{})),
      ?assertEqual(
        [{3, three}, {5, five}, {7, seven}],
        zaya_pterm:find(Ref, #{start => 2})
      ),
      ?assertEqual(
        [{1, one}, {3, three}, {5, five}],
        zaya_pterm:find(Ref, #{stop => 5})
      ),
      ?assertEqual(
        [{3, three}, {5, five}],
        zaya_pterm:find(Ref, #{start => 2, stop => 5})
      ),
      ?assertEqual(
        [{1, one}, {3, three}],
        zaya_pterm:find(Ref, #{limit => 2})
      ),
      ?assertEqual(
        [{3, three}, {5, five}],
        zaya_pterm:find(Ref, #{start => 2, stop => 5, limit => 2})
      ),
      ?assertEqual(
        [{3, three}, {5, five}, {7, seven}],
        zaya_pterm:find(Ref, #{ms => MSAtLeastThree})
      ),
      ?assertEqual(
        [{3, three}, {5, five}],
        zaya_pterm:find(Ref, #{ms => MSAtLeastThree, limit => 2})
      ),
      ?assertEqual(
        [{3, three}, {5, five}],
        zaya_pterm:find(Ref, #{start => 2, stop => 5, ms => MSAtLeastThree})
      ),
      ?assertEqual(
        [{3, three}],
        zaya_pterm:find(Ref, #{start => 2, stop => 7, ms => MSAtLeastThree, limit => 1})
      )
    end
  ).

fold_and_copy_test(Config)->
  MSValuesAtLeastThree = [{{'$1', '$2'}, [{'>=', '$1', 3}], ['$2']}],
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm:write(Ref, sample_records()),
      ?assertEqual(
        [seven, five, three],
        zaya_pterm:foldl(
          Ref,
          #{ms => MSValuesAtLeastThree},
          fun(Value, Acc)-> [Value | Acc] end,
          []
        )
      ),
      ?assertEqual(
        [1, 3, 5],
        zaya_pterm:foldr(
          Ref,
          #{start => 6},
          fun({Key, _Value}, Acc)-> [Key | Acc] end,
          []
        )
      ),
      ?assertEqual(
        [1, 3, 5],
        zaya_pterm:foldr(
          Ref,
          #{start => 5},
          fun({Key, _Value}, Acc)-> [Key | Acc] end,
          []
        )
      ),
      ?assertEqual(
        [five, three, one],
        zaya_pterm:foldl(
          Ref,
          #{stop => 5},
          fun({_K, V}, Acc)-> [V | Acc] end,
          []
        )
      ),
      ?assertEqual(
        [three, five, seven],
        zaya_pterm:foldr(
          Ref,
          #{stop => 3},
          fun({_K, V}, Acc)-> [V | Acc] end,
          []
        )
      ),
      ?assertEqual(
        [{5, five}, {3, three}, {1, one}],
        zaya_pterm:foldl(
          Ref,
          #{},
          fun({5, five} = Rec, Acc)-> throw({stop, [Rec | Acc]});
             (Rec, Acc)-> [Rec | Acc]
          end,
          []
        )
      ),
      ?assertEqual(
        [7, 5, 3, 1],
        zaya_pterm:copy(
          Ref,
          fun({Key, _Value}, Acc)-> [Key | Acc] end,
          []
        )
      )
    end
  ).

dump_batch_and_pool_batch_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm:dump_batch(Ref, [{raw_a, 10}, {raw_b, 20}]),
      ?assertEqual(
        #{raw_a => 10, raw_b => 20},
        read_map(Ref, [raw_a, raw_b])
      ),

      ok =
        zaya_pterm:pool_batch(
          Ref,
          [
            {write, [{raw_c, 30}]},
            {write, [{raw_d, 40}]},
            {delete, [raw_a]},
            {write, [{raw_e, 50}]},
            {delete, []}
          ]
        ),
      ?assertEqual(
        #{raw_b => 20, raw_c => 30, raw_d => 40, raw_e => 50},
        read_map(Ref, [raw_b, raw_c, raw_d, raw_e])
      ),
      ?assertEqual([], zaya_pterm:read(Ref, [raw_a]))
    end
  ).

transaction_api_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm:write(Ref, [{keep, 1}, {drop, 2}, {stay, 3}]),
      ok = zaya_pterm:commit(Ref, [{keep, 10}, {add, 11}], [drop]),
      ?assertEqual(
        #{keep => 10, add => 11, stay => 3},
        read_map(Ref, [keep, add, stay])
      ),
      ?assertEqual([], zaya_pterm:read(Ref, [drop])),

      ok = zaya_pterm:commit(Ref, [], []),
      ok = zaya_pterm:write(Ref, []),
      ok = zaya_pterm:delete(Ref, []),
      ?assertEqual(
        #{keep => 10, add => 11, stay => 3},
        read_map(Ref, [keep, add, stay])
      )
    end
  ).

commit_bypass_threshold_test(Config)->
  Limit = ?BYPASS_BATCH_SIZE,
  Half = Limit div 2,
  %% the limit applies to both lists together
  Cases = [
    {Limit, 0}, {0, Limit}, {Half, Limit - Half},
    {Limit, 1}, {1, Limit}, {Limit + 1, 0}, {0, Limit + 1}, {Limit, Limit}
  ],
  with_ref(
    Config,
    fun(Ref)->
      [
        begin
          Write = [{{Case, write, Index}, new} || Index <- lists:seq(1, WriteSize)],
          Delete = [{Case, delete, Index} || Index <- lists:seq(1, DeleteSize)],
          ok = zaya_pterm:write(Ref, [{Key, old} || Key <- Delete]),
          ?assertEqual(
            expected_pool_calls(Config, WriteSize + DeleteSize),
            pool_calls(fun()-> ok = zaya_pterm:commit(Ref, Write, Delete) end)
          ),
          ?assertEqual(Write, zaya_pterm:read(Ref, keys(Write) ++ Delete))
        end
       || {WriteSize, DeleteSize} = Case <- Cases
      ],

      %% a key in both lists ends up deleted, pooled or not
      [
        begin
          Write = [{{both, Size, Index}, new} || Index <- lists:seq(1, Size)],
          [{Both, new} | Rest] = Write,
          ?assertEqual(
            expected_pool_calls(Config, Size + 1),
            pool_calls(fun()-> ok = zaya_pterm:commit(Ref, Write, [Both]) end)
          ),
          ?assertEqual(Rest, zaya_pterm:read(Ref, keys(Write)))
        end
       || Size <- [Limit - 1, Limit]
      ]
    end
  ).

prepare_rollback_roundtrip_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm:write(Ref, [{item, original}, {drop, old}]),
      {RollbackWrite, RollbackDelete} =
        zaya_pterm:prepare_rollback(Ref, [{item, updated}, {fresh, new}], [drop, missing]),
      ok = zaya_pterm:commit(Ref, [{item, updated}, {fresh, new}], [drop, missing]),
      ok = zaya_pterm:commit(Ref, RollbackWrite, RollbackDelete),
      ?assertEqual(
        #{item => original, drop => old},
        read_map(Ref, [item, drop])
      ),
      ?assertEqual([], zaya_pterm:read(Ref, [fresh, missing]))
    end
  ).

prepare_rollback_unchanged_write_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm:write(Ref, [{same, value}, {delete_me, doomed}]),
      {RollbackWrite, RollbackDelete} =
        zaya_pterm:prepare_rollback(
          Ref,
          [{same, value}, {new_key, new_value}],
          [delete_me, missing_key]
        ),
      ?assertEqual([{delete_me, doomed}], RollbackWrite),
      ?assertEqual([new_key], RollbackDelete)
    end
  ).

is_persistent_test(_Config)->
  ?assertEqual(false, zaya_pterm:is_persistent()).

-spec failed_update_releases_lock_test(list()) -> ok.
failed_update_releases_lock_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      ok = zaya_pterm:write(Ref, [{existing, original}]),
      ?assertError(
        function_clause,
        zaya_pterm:dump_batch(Ref, [{existing, changed}, invalid_record])
      ),
      ?assertEqual([{existing, original}], zaya_pterm:read(Ref, [existing])),

      % Keep the failed caller alive so its exit cannot release a leaked lock.
      {Writer, Monitor} = spawn_monitor(fun()->
        ok = zaya_pterm:write(Ref, [{after_failure, ok}])
      end),
      receive
        {'DOWN', Monitor, process, Writer, Reason}->
          ?assertEqual(normal, Reason)
      after
        5000 ->
          exit(Writer, kill),
          ct:fail(lock_not_released)
      end,
      ?assertEqual([{after_failure, ok}], zaya_pterm:read(Ref, [after_failure]))
    end
  ).

concurrent_write_callers_test(Config)->
  with_ref(
    Config,
    fun(Ref)->
      Parent = self(),
      Keys = lists:seq(1, 8),
      [
        spawn(fun()->
          Parent ! {writer_result, Key, catch zaya_pterm:write(Ref, [{Key, Key * 10}])}
        end)
       || Key <- Keys
      ],
      Results = collect_results(length(Keys), []),
      ?assertEqual([], [Result || {_Key, Result} <- Results, Result =/= ok]),
      ?assertEqual(
        maps:from_list([{Key, Key * 10} || Key <- Keys]),
        read_map(Ref, Keys)
      )
    end
  ).

%% Pooled and bypassing writers run side by side, each on its own keys
concurrent_mixed_size_callers_test(Config)->
  Batches = [
    [{{Size, Caller, Index}, Index} || Index <- lists:seq(1, Size)]
   || Size <- [1 | threshold_sizes()],
      Caller <- [1, 2]
  ],
  Stored = with_ref(
    Config,
    fun(Ref)->
      Parent = self(),
      [
        spawn(fun()->
          Parent ! {writer_result, hd(KVs), catch zaya_pterm:write(Ref, KVs)}
        end)
       || KVs <- Batches
      ],
      Results = collect_results(length(Batches), []),
      ?assertEqual([], [Result || {_Key, Result} <- Results, Result =/= ok]),
      zaya_pterm:find(Ref, #{})
    end
  ),
  ?assertEqual(lists:sort(lists:append(Batches)), Stored).

with_ref(Config, Fun)->
  Ref = zaya_pterm:create(backend_params(Config)),
  try
    assert_mode_ref(Config, Ref),
    Fun(Ref)
  after
    ok = zaya_pterm:close(Ref)
  end.

backend_params(Config)->
  ?config(backend_params, Config).

assert_default_pool_ref(Ref)->
  ?assert(is_pid(ref_pool(Ref))).

assert_mode_ref(Config, Ref)->
  case ?config(mode, Config) of
    pool->
      ?assert(is_pid(ref_pool(Ref)));
    direct->
      ?assertEqual(disabled, ref_pool(Ref))
  end.

ref_pool(Ref)->
  element(4, Ref).

sample_records()->
  [{1, one}, {3, three}, {5, five}, {7, seven}].

read_map(Ref, Keys)->
  maps:from_list(zaya_pterm:read(Ref, Keys)).

keys(KVs)->
  [Key || {Key, _Value} <- KVs].

threshold_sizes()->
  [
    ?BYPASS_BATCH_SIZE - 1,
    ?BYPASS_BATCH_SIZE,
    ?BYPASS_BATCH_SIZE + 1,
    ?BYPASS_BATCH_SIZE * 5
  ].

%% Pool calls an operation on that many records has to make
expected_pool_calls(Config, Size)->
  case ?config(mode, Config) of
    pool when Size =< ?BYPASS_BATCH_SIZE -> 1;
    _ -> 0
  end.

%% Pool calls the calling process makes while it runs Fun
pool_calls(Fun)->
  Self = self(),
  Tracer = spawn_link(fun()-> count_pool_calls(0) end),
  erlang:trace_pattern({zaya_pool, call, 2}, true, [global]),
  erlang:trace(Self, true, [call, {tracer, Tracer}]),
  try
    Fun()
  after
    erlang:trace(Self, false, [call]),
    erlang:trace_pattern({zaya_pool, call, 2}, false, [global])
  end,
  Delivered = erlang:trace_delivered(Self),
  receive {trace_delivered, Self, Delivered}-> ok end,
  Tracer ! {count, Self},
  receive {pool_calls, Tracer, Count}-> Count end.

count_pool_calls(Count)->
  receive
    {trace, _Pid, call, {zaya_pool, call, _Args}}->
      count_pool_calls(Count + 1);
    {count, From}->
      From ! {pool_calls, self(), Count}
  end.

collect_results(0, Results)->
  Results;
collect_results(Count, Results)->
  receive
    {writer_result, Key, Result}->
      collect_results(Count - 1, [{Key, Result} | Results])
  after
    5000 ->
      ct:fail(timeout)
  end.
