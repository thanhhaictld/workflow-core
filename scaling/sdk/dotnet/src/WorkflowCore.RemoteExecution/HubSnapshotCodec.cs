using System.Numerics;
using System.Text.Json;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;
using Newtonsoft.Json.Serialization;
using WorkflowCore.Models;

namespace WorkflowCore.RemoteExecution;

/// <summary>Portable JSON. Only locally registered definitions choose CLR data
/// types; no type name received over the wire is ever used to load a type.
/// Runtime-owned pointer state has explicit language-neutral discriminators.</summary>
public sealed class HubSnapshotCodec
{
    private readonly HubNativeCatalog _catalog;
    private readonly JsonSerializerSettings? _sharedSettings;
    public HubSnapshotCodec(HubNativeCatalog catalog) : this(catalog,null) { }
    public HubSnapshotCodec(HubNativeCatalog catalog,bool? reuseContracts)
    {
        _catalog=catalog;
        if(reuseContracts ?? Environment.GetEnvironmentVariable("WFC_HUB_REUSE_SNAPSHOT_CONTRACTS") is "true" or "1" or "True")
            _sharedSettings=CreateSettings();
    }
    private JsonSerializerSettings Settings=>_sharedSettings??CreateSettings();
    private static JsonSerializerSettings CreateSettings()=>new()
    {
        TypeNameHandling=TypeNameHandling.None,
        MetadataPropertyHandling=MetadataPropertyHandling.Ignore,
        DateParseHandling=DateParseHandling.None,
        DateTimeZoneHandling=DateTimeZoneHandling.Utc,
        ContractResolver=new PortableResolver(),
        Converters=[new JsonElementConverter()]
    };
    private Newtonsoft.Json.JsonSerializer Serializer()=>Newtonsoft.Json.JsonSerializer.Create(Settings);

    public JsonElement EncodeValue(object? value)=>Encode(value);
    public object? DecodeValue(JsonElement value)=>DecodeUntyped(value);
    internal static object? DecodeUntyped(JsonElement value)=>ReadValue(Parse(value));
    public JsonElement Encode(object? value)
    {
        var serializer=Serializer();
        JToken token;
        if(value is WorkflowInstance workflow)
        {
            var document=JObject.FromObject(workflow,serializer);
            document["executionPointers"]=new JArray(workflow.ExecutionPointers.Select(p=>WritePointer(p,serializer)));
            token=document;
        }
        else if(value is ExecutionPointer pointer)token=WritePointer(pointer,serializer);
        else token=value is null?JValue.CreateNull():JToken.FromObject(value,serializer);
        using var json=JsonDocument.Parse(token.ToString(Formatting.None));
        return json.RootElement.Clone();
    }
    public T Decode<T>(JsonElement value)
    {
        if(typeof(T)==typeof(WorkflowInstance))
            return (T)(object)DecodeWorkflow(value);
        if(typeof(T)==typeof(ExecutionPointer))
            return (T)(object)ReadPointer((JObject)Parse(value),Serializer());
        return (T)(Decode(value,typeof(T))??throw new InvalidOperationException("Empty portable value"));
    }
    public object? Decode(JsonElement value,Type type)
    {
        if(type==typeof(object))return DecodeValue(value);
        return JsonConvert.DeserializeObject(value.GetRawText(),type,Settings);
    }
    public WorkflowInstance DecodeWorkflow(JsonElement value,string? hub=null)
    {
        var serializer=Serializer();
        var doc=(JObject)Parse(value);
        var definitionId=(string?)doc["workflowDefinitionId"]??throw new InvalidOperationException("Missing definition identity");
        var version=(int?)doc["version"]??throw new InvalidOperationException("Missing definition version");
        var definition=hub is null?_catalog.FindUnique(definitionId,version):_catalog.Find(hub,definitionId,version);
        var data=doc["data"];
        var pointers=doc["executionPointers"] as JArray??throw new InvalidOperationException("Missing execution pointers");
        // Rehydrate the data from the local definition, not from the document.
        doc.Remove("data");doc.Remove("executionPointers");
        var workflow=doc.ToObject<WorkflowInstance>(serializer)??throw new InvalidOperationException("Empty workflow snapshot");
        workflow.Data=definition.DataType==typeof(object)?ReadValue(data):data?.ToObject(definition.DataType,serializer);
        foreach(var p in pointers)workflow.ExecutionPointers.Add(ReadPointer((JObject)p,serializer));
        return workflow;
    }
    private static JObject WritePointer(ExecutionPointer p,Newtonsoft.Json.JsonSerializer serializer)
    {
        var doc=JObject.FromObject(p,serializer);
        doc["persistenceKind"]=p.PersistenceData switch
        {
            IteratorPersistenceData=>"iterator",
            ControlPersistenceData=>"control",
            SchedulePersistenceData=>"schedule",
            _=>"json"
        };
        doc["eventKind"]=p.EventData switch
        {
            HubActivityReply=>"activity-reply",
            ActivityResult=>"activity-result",
            _=>"json"
        };
        return doc;
    }
    private static ExecutionPointer ReadPointer(JObject doc,Newtonsoft.Json.JsonSerializer serializer)
    {
        var pointer=doc.ToObject<ExecutionPointer>(serializer)??throw new InvalidOperationException("Empty execution pointer");
        pointer.PersistenceData=(string?)doc["persistenceKind"] switch
        {
            "iterator"=>doc["persistenceData"]?.ToObject<IteratorPersistenceData>(serializer),
            "control"=>doc["persistenceData"]?.ToObject<ControlPersistenceData>(serializer),
            "schedule"=>doc["persistenceData"]?.ToObject<SchedulePersistenceData>(serializer),
            "json"=>pointer.PersistenceData,
            _=>throw new InvalidOperationException("Unknown pointer persistence kind")
        };
        pointer.EventData=(string?)doc["eventKind"] switch
        {
            "activity-reply"=>doc["eventData"]?.ToObject<HubActivityReply>(serializer),
            "activity-result"=>doc["eventData"]?.ToObject<ActivityResult>(serializer),
            "json"=>pointer.EventData,
            _=>throw new InvalidOperationException("Unknown pointer event kind")
        };
        return pointer;
    }
    // JSON scalars use predictable CLR primitives; complex untyped values stay
    // JSON trees, and can be mapped into a declared local property type.
    private static object? ReadValue(JToken? token)=>token?.Type switch
    {
        null or JTokenType.Null or JTokenType.Undefined=>null,
        JTokenType.Integer=>Integer(token),
        JTokenType.Float=>token.Value<double>(),
        JTokenType.Boolean=>token.Value<bool>(),
        JTokenType.String=>token.Value<string>(),
        _=>token.DeepClone()
    };
    private static JToken Parse(JsonElement value)
    {
        using var text = new StringReader(value.GetRawText());
        using var reader = new JsonTextReader(text) { DateParseHandling = DateParseHandling.None };
        return JToken.Load(reader);
    }

    private static object Integer(JToken token)
    {
        if (((JValue)token).Value is BigInteger large)
            return large;

        var n=token.Value<long>();
        if(n>=int.MinValue&&n<=int.MaxValue)return (int)n;
        return n;
    }
    private sealed class PortableResolver : DefaultContractResolver
    {
        private readonly JsonConverter _object=new PortableObjectConverter();

        public PortableResolver()
        {
            NamingStrategy = new CamelCaseNamingStrategy
            {
                ProcessDictionaryKeys = false,
                ProcessExtensionDataNames = false,
                OverrideSpecifiedNames = false
            };
        }

        protected override Newtonsoft.Json.Serialization.JsonProperty CreateProperty(System.Reflection.MemberInfo member,MemberSerialization serialization)
        {
            var p=base.CreateProperty(member,serialization);
            if(p.PropertyType==typeof(object))p.Converter=_object;
            return p;
        }
        protected override JsonDictionaryContract CreateDictionaryContract(Type type)
        {
            var c=base.CreateDictionaryContract(type);
            if(c.DictionaryValueType==typeof(object))c.ItemConverter=_object;
            return c;
        }
        protected override JsonArrayContract CreateArrayContract(Type type)
        {
            var c=base.CreateArrayContract(type);
            if(c.CollectionItemType==typeof(object))c.ItemConverter=_object;
            return c;
        }
    }
    private sealed class PortableObjectConverter : JsonConverter
    {
        public override bool CanWrite=>false;
        public override bool CanConvert(Type type)=>type==typeof(object);
        public override void WriteJson(JsonWriter writer,object? value,Newtonsoft.Json.JsonSerializer serializer)=>throw new NotSupportedException();
        public override object? ReadJson(JsonReader reader,Type type,object? existing,Newtonsoft.Json.JsonSerializer serializer)
            =>ReadValue(JToken.Load(reader));
    }
    private sealed class JsonElementConverter : JsonConverter<JsonElement>
    {
        public override void WriteJson(JsonWriter writer,JsonElement value,Newtonsoft.Json.JsonSerializer serializer)
            =>writer.WriteRawValue(value.ValueKind==JsonValueKind.Undefined?"null":value.GetRawText());
        public override JsonElement ReadJson(JsonReader reader,Type type,JsonElement existing,bool hasExisting,Newtonsoft.Json.JsonSerializer serializer)
        {
            using var doc=JsonDocument.Parse(JToken.Load(reader).ToString(Formatting.None));
            return doc.RootElement.Clone();
        }
    }
}
