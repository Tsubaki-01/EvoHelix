export function parseEditor(text, type, t) {
  let value;
  try {
    value = JSON.parse(text);
  } catch (error) {
    throw new Error(t('JSON 格式错误', 'Invalid JSON') + ' · ' + error.message);
  }
  if (type === 'samples') {
    if (!Array.isArray(value) || !value.length)
      throw new Error(t('samples 必须是非空数组', 'Provide a non-empty samples array'));
    return value;
  }
  if (!value || typeof value !== 'object' || Array.isArray(value))
    throw new Error(t('请输入 JSON 对象', 'Enter a JSON object'));
  if (type === 'config' && !('payload' in value))
    throw new Error(t('配置需要 payload', 'Config requires payload'));
  if (type === 'dataset' && !(Array.isArray(value.cases) && value.cases.length))
    throw new Error(t('数据集需要非空 cases 数组', 'Dataset requires a non-empty cases array'));
  return value;
}

export function formValues(form) {
  const values = {};
  for (const [name, value] of new FormData(form)) {
    if (value.trim())
      values[name] = form.elements.namedItem(name).type === 'number' ? Number(value) : value.trim();
  }
  return values;
}
