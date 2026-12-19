import { Placeholder, useUI } from '../ui';

export default function Releases(props) {
  const { t } = useUI();
  return <Placeholder title={t('发布', 'Releases')} {...props} />;
}
