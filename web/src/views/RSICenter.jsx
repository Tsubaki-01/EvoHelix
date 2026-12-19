import { Placeholder, useUI } from '../ui';

export default function RSICenter(props) {
  const { t } = useUI();
  return <Placeholder title={t('RSI 中心', 'RSI Center')} {...props} />;
}
